package app

import (
	"fmt"

	"github.com/talx-hub/goph-kafker/internal/config"
)

type App struct {
	cfg *config.Config
}

func NewApp() (*App, error) {
	a := &App{
		cfg: &config.Config{},
	}

	rootCmd, err := config.NewRootCmd(a.cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create rootCmd: %w", err)
	}

	err = rootCmd.Execute()
	if err != nil {
		return nil, fmt.Errorf("failed to execute rootCmd: %w", err)
	}

	return a, nil
}
