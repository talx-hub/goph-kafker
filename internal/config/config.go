package config

import (
	"fmt"

	"github.com/spf13/cobra"
)

type Config struct {
	Bootstrap string
	Topic     string
}

func NewRootCmd(cfg *Config) (*cobra.Command, error) {
	cmd := &cobra.Command{
		Use:   "kafkatool",
		Short: "Kafka command line tool",
		RunE: func(cmd *cobra.Command, args []string) error {
			if cfg == nil {
				return fmt.Errorf("config is nil")
			}

			fmt.Println("bootstrap:", cfg.Bootstrap)
			fmt.Println("topic:", cfg.Topic)
			return nil
		},
	}
	cmd.Flags().StringVar(&cfg.Bootstrap, "bootstrap", "", "Kafka bootstrap server")
	cmd.Flags().StringVar(&cfg.Topic, "topic", "", "Kafka topic name")

	err := cmd.MarkFlagRequired("bootstrap")
	if err != nil {
		return nil, fmt.Errorf("bootstrap MarkFlagRequired failed: %w", err)
	}
	err = cmd.MarkFlagRequired("topic")
	if err != nil {
		return nil, fmt.Errorf("topic MarkFlagRequired failed: %w", err)
	}

	return cmd, nil
}
