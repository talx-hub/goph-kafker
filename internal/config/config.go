package config

import (
	"fmt"

	"github.com/spf13/cobra"
)

type Config struct {
	Topics           []string
	Bootstrap        string
	ConsumerGroup    string
	SRURL            string
	EnableAutoCommit bool
}

func New() (*Config, error) {
	cfg := &Config{}
	rootCmd, err := newRootCmd(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create rootCmd: %w", err)
	}

	err = rootCmd.Execute()
	if err != nil {
		return nil, fmt.Errorf("failed to execute rootCmd: %w", err)
	}

	if len(cfg.Topics) == 0 {
		return nil, fmt.Errorf("topics list is empty")
	}

	return cfg, nil
}

func newRootCmd(cfg *Config) (*cobra.Command, error) {
	cmd := &cobra.Command{
		Use:   "kafkatool",
		Short: "Kafka command line tool",
		RunE: func(cmd *cobra.Command, args []string) error {
			if cfg == nil {
				return fmt.Errorf("config is nil")
			}

			fmt.Println("bootstrap server:", cfg.Bootstrap)
			fmt.Println("topics:", cfg.Topics)
			fmt.Println("schema registry server:", cfg.SRURL)
			//fmt.Println("group:", cfg.ConsumerGroup)
			return nil
		},
	}
	cmd.Flags().StringVar(&cfg.Bootstrap, "bootstrap", "", "Kafka bootstrap server")
	//cmd.Flags().StringVar(&cfg.ConsumerGroup, "group", "", "Kafka consumer group")
	cmd.Flags().StringSliceVar(&cfg.Topics, "topics", []string{}, "Kafka topic name")
	cmd.Flags().StringVar(&cfg.SRURL, "sr-url", "", "SchemaRegistry server URL")

	if err := cmd.MarkFlagRequired("bootstrap"); err != nil {
		return nil, fmt.Errorf("bootstrap MarkFlagRequired failed: %w", err)
	}
	//if err := cmd.MarkFlagRequired("group"); err != nil {
	//	return nil, fmt.Errorf("group MarkFlagRequired failed: %w", err)
	//}
	if err := cmd.MarkFlagRequired("topics"); err != nil {
		return nil, fmt.Errorf("topics MarkFlagRequired failed: %w", err)
	}
	if err := cmd.MarkFlagRequired("sr-url"); err != nil {
		return nil, fmt.Errorf("sr-url MarkFlagRequired failed: %w", err)
	}

	return cmd, nil
}
