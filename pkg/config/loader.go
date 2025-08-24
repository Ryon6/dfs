package config

import (
	"fmt"
	"os"
	"strings"

	"github.com/spf13/viper"
)

const (
	EnvConfigPath = "CONFIG_PATH"
	EnvConfigName = "CONFIG_NAME"
	EnvConfigType = "CONFIG_TYPE"

	EnvConfig = "CONFIG"
)

type ConfigInput struct {
	Path string // 配置文件路径
	Name string // 配置文件名称
	Type string // 配置文件类型
}

// LoadConfig 加载配置文件并支持环境变量覆盖
func LoadConfig(input ConfigInput, cfg any) error {
	// 优先从环境变量获取配置路径、名称、类型
	if env := os.Getenv(EnvConfigPath); env != "" {
		input.Path = env
	}
	if env := os.Getenv(EnvConfigName); env != "" {
		input.Name = env
	}
	if env := os.Getenv(EnvConfigType); env != "" {
		input.Type = env
	}

	viper.SetConfigName(input.Name)
	viper.SetConfigType(input.Type)
	viper.AddConfigPath(input.Path)

	// 支持环境变量自动覆盖（如 DATABASE_USER 覆盖 database.user）
	viper.AutomaticEnv()
	viper.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))

	// 读取配置文件
	if err := viper.ReadInConfig(); err != nil {
		return fmt.Errorf("error reading config file: %w", err)
	}

	// 使用 Unmarshal 自动映射配置
	if err := viper.Unmarshal(cfg); err != nil {
		return fmt.Errorf("error unmarshalling config: %w", err)
	}

	viper.Set(EnvConfig, cfg) // 设置全局配置

	return nil
}
