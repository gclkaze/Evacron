package main

import (
	"fmt"

	"github.com/gclkaze/evacron/internal/app"
)

func main() {
	evacron := app.NewEvacron("evacron", true)
	err := evacron.Start(true)
	if err != nil {
		fmt.Print(err.Error())
	}
}
