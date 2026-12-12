package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gclkaze/evacron/internal/events"
	"github.com/gclkaze/evacron/internal/fs"
	"github.com/gclkaze/evacron/internal/output"
	"github.com/gclkaze/evacron/internal/runtime"
	"github.com/gclkaze/evacron/internal/services"
	"github.com/gclkaze/evacron/pkg/log"
	"github.com/gclkaze/evacron/pkg/models"
	"github.com/gclkaze/evacron/pkg/utils"
	"github.com/magiconair/properties"
)

type Evacron struct {
	logger       output.Printer
	schedService *services.JobSchedulerService
	wsServer     *services.WSServer
	jobLogger    *services.JobRingLogger
	appName      string
	onError      bool

	bus    *events.Bus
	runner *runtime.CommandRunner

	properties *properties.Properties
	propsPath  string

	paths       *fs.Paths
	jobFilePath string

	ctx    context.Context
	cancel context.CancelFunc

	wg sync.WaitGroup

	verboseOutput bool

	evaExecutable string
	evaArgs       string
}

func NewEvacron(appName string, verbose bool) *Evacron {
	bus := events.NewBus()
	runner := runtime.NewCommandRunner(bus)

	scheduler, _ := services.NewJobSchedulerService(
		runner,
		services.Options{
			WithSeconds:        true,
			SkipIfStillRunning: true,
			Logger:             log.CreateLogger(nil),
		},
	)

	return &Evacron{schedService: scheduler, logger: output.NewConsolePrinter(verbose), appName: appName, bus: bus, runner: runner, verboseOutput: verbose}
}

func (inst *Evacron) Cancel() {
	if inst.cancel != nil {
		inst.cancel()
	}
}

func (inst *Evacron) Start(blocking bool) error {
	//read state
	err := inst.loadState()
	if err != nil {
		if !strings.Contains(err.Error(), "no jobs defined in") {
			inst.onError = true
			inst.logger.Error(err)
			return err
		}
	}
	if inst.cancel != nil {
		return errors.New("evacron already started")
	}

	// 🔑 Context is created HERE
	inst.ctx, inst.cancel = context.WithCancel(context.Background())

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigCh
		inst.logger.Info("Signal received -> cancelling evacron")
		inst.Cancel() // or inst.Stop(), or inst.cancel() if accessible
	}()

	if blocking {
		err = inst.RunBlocking()
		if err != nil {
			inst.onError = true
			inst.logger.Error(err)
		}
		return err
	}
	//start running
	err = inst.run()
	if err != nil {
		inst.onError = true
		inst.logger.Error(err)
	}
	return err
}

func (inst *Evacron) loadState() error {
	paths, propsPath, exists, err := fs.EnsurePropertiesFile(inst.appName, "application.properties")
	if err != nil {
		return err
	}

	inst.paths = &paths
	inst.propsPath = propsPath

	inst.logger.Info("Config dir:" + paths.Config)
	inst.logger.Info("Lib dir:" + paths.Lib)
	inst.logger.Info("Logs dir:" + paths.Logs)
	inst.logger.Info("Properties:" + propsPath + "exists?" + utils.BoolToString(exists))

	if !exists {
		defaultProps := []byte("port=8123\nlog.level=info\njobs_file=jobs.json")
		// safest write:
		if err := fs.WriteFileAtomic(propsPath, defaultProps, 0o644); err != nil {
			inst.logger.ErrorWithMessage("create default properties failed:", err)
			return err
		}
		inst.logger.Info("Created default properties:" + propsPath)
	}

	err = inst.readProperties()
	if err != nil {
		return err
	}

	//props *properties.Properties, logPath string
	inst.jobLogger, err = services.NewJobRingLogger(inst.properties, inst.paths.Logs, inst.logger)
	if err != nil {
		return err
	}

	err = inst.loadRunnerProperties()
	if err != nil {
		return err
	}

	err = inst.setupFolders()
	if err != nil {
		return err
	}

	tokenPath, err := fs.DefaultTokenPath(inst.appName)
	if err != nil {
		return err
	}
	token, err := fs.LoadOrCreateToken(tokenPath)
	if err != nil {
		return err
	}
	inst.logger.Info("WebSocket token file:" + tokenPath)

	inst.wsServer = services.NewWSServer(inst.properties, inst.verboseOutput, inst.schedService, inst.runner, token)
	return inst.loadJobs()
}

func (inst *Evacron) loadJobs() error {
	jobsFile := inst.getJobsFilePath()
	if jobsFile == "" {
		return fmt.Errorf("couldn't retrieve job file-the job file is empty")
	}

	jobs, err := inst.schedService.LoadJobsFromFile(jobsFile)
	if err != nil {
		return err
	}

	err = inst.LoadJobs(jobs)
	if err != nil {
		return err
	}
	return err
}

func (inst *Evacron) loadRunnerProperties() error {
	inst.evaExecutable = inst.properties.GetString("eva_executable", "")
	inst.evaExecutable = strings.TrimSpace(inst.evaExecutable)

	if !utils.FileExists(inst.evaExecutable) {
		return fmt.Errorf("%s does not exist or is not a file", inst.evaExecutable)
	}

	inst.evaArgs = inst.properties.GetString("eva_args", "")

	inst.runner.Setup(inst.evaExecutable, strings.Split(inst.evaArgs, " "), inst.jobLogger)
	return nil
}

func (inst *Evacron) getJobsFilePath() string {
	return inst.jobFilePath
}

func (inst *Evacron) setupFolders() error {
	if inst.properties == nil {
		return fmt.Errorf("couldn't read properties")
	}

	if inst.paths == nil {
		return fmt.Errorf("couldn't setup the app folders")
	}

	fn := inst.properties.GetString("jobs_file", "job.json")

	thePaths := []string{inst.paths.Config, inst.paths.Lib, inst.paths.Logs}
	for i := range thePaths {
		if !utils.FolderExists(thePaths[i]) {
			err := utils.CreateFolder(thePaths[i])
			if err != nil {
				return err
			}
		}
	}

	jobsFile := filepath.Join(inst.paths.Lib, fn)
	if !utils.FileExists(jobsFile) {
		if err := fs.WriteFileAtomic(jobsFile, []byte("{}"), 0o644); err != nil {
			inst.logger.ErrorWithMessage("create default properties failed:", err)
			return err
		}
	}

	inst.jobFilePath = jobsFile

	return nil

}

func (inst *Evacron) readProperties() error {
	props, err := properties.LoadFile(inst.propsPath, properties.UTF8)
	if err != nil {
		return fmt.Errorf("couldn't read application properties file %s: %w", inst.propsPath, err)
	}
	inst.properties = props
	return nil
}

func (inst *Evacron) LoadJobs(jobs []models.Job) error {
	inst.logger.Info(fmt.Sprintf("Loading %d jobs", len(jobs)))
	for i := range jobs {
		job := jobs[i]
		err := inst.schedService.AddJob(job)
		if err != nil {
			return err
		}
	}

	return nil
}

func (inst *Evacron) run() error {
	if inst.onError {
		return fmt.Errorf("initialization hasn't completed successfully..cannot proceed with running the scheduler")
	}
	inst.schedService.Start()
	defer inst.schedService.Stop()

	inst.wg.Add(1)
	err := inst.wsServer.Start(inst.ctx)
	return err
}

func (inst *Evacron) RunBlocking() error {
	if inst.onError {
		return fmt.Errorf("initialization hasn't completed successfully..cannot proceed with running the scheduler")
	}

	inst.schedService.Start()

	errCh := make(chan error, 1)
	inst.wg.Add(1)
	go func() {
		defer inst.wg.Done()
		err := inst.wsServer.StartBlocking(inst.ctx)
		if err == http.ErrServerClosed {
			err = nil
		}
		errCh <- err
	}()
	select {
	case <-inst.ctx.Done():
		inst.Stop()
		return nil

	case err := <-errCh:
		// server exited
		if err != nil {
			inst.cancel() // request full shutdown
		}
		inst.Stop()
		return err
	}
}

func (inst *Evacron) Stop() {
	if inst.cancel == nil {
		return
	}

	inst.logger.Info("Stopping " + inst.appName)
	// Signal all goroutines to stop
	inst.cancel()

	// Stop WS server (should call httpServer.Shutdown internally with timeout ctx)
	_ = inst.wsServer.Stop()

	// Stop scheduler (your schedService.Stop returns a context)
	ctx := inst.schedService.Stop()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
	}

	// Wait for goroutines started by Evacron (e.g., StartBlocking goroutine)
	inst.wg.Wait()

	// Clear runtime state
	inst.cancel = nil
	inst.ctx = nil
}
