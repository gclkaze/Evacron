APP_NAME := evacron-mock-service.exe
CMD_DIR  := cmd/evacron-mock-service
MAIN     := $(CMD_DIR)/main.go
BUILD_DIR := build

.PHONY: all build run clean

all: build

build:
	mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/$(APP_NAME) $(MAIN)

run: build
	./$(BUILD_DIR)/$(APP_NAME)

clean:
	rm -rf $(BUILD_DIR)
