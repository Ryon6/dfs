package core

import (
	"errors"
	"minfs/internal/metaserver/types"
)

// 重新导出相关类型

type WritePlan = types.WritePlan
type BlockWritePlan = types.BlockWritePlan
type WritePlanType = types.WritePlanType
type ReadPlan = types.ReadPlan
type BlockReadPlan = types.BlockReadPlan
type DeleteBlock = types.DeleteBlock
type UpdateDataServerCommandResult = types.UpdateDataServerCommandResult
type ReplicaBlockInfo = types.ReplicaBlockInfo
type DeleteCommandResult = types.DeleteCommandResult
type ApplyFuture = types.ApplyFuture
type DataServerMetadata = types.DataServerMetadata // MetadataManager需要实时维护dataserver的元信息
type DSDynamicMetadata = types.DSDynamicMetadata

// 常量重新导出
const (
	WritePlanType_INLINE  = types.WritePlanType_INLINE
	WritePlanType_CHUNKED = types.WritePlanType_CHUNKED
)

var (
	ErrNamespaceNotFound = errors.New("命名空间不存在")
	ErrPathNotExist      = errors.New("路径不存在")
	ErrPathExist         = errors.New("路径已存在")
	ErrNotDirectory      = errors.New("不是目录")
	ErrNotFile           = errors.New("不是文件")
	ErrNotEmpty          = errors.New("目录不为空")
	ErrCannotDeleteRoot  = errors.New("无法删除根目录")

	ErrNotEnoughDataServers = errors.New("没有足够的活动数据服务器来满足副本要求")
	ErrBlockNotFound        = errors.New("数据块不存在")
)

// MetadataManagerConfig 包含了 MetadataManager 运行所需的配置项。
type MetadataManagerConfig struct {
	ReplicationFactor  uint8  `json:"replication_factor" mapstructure:"replication_factor"`     // 默认的副本数量
	SmallFileThreshold uint64 `json:"small_file_threshold" mapstructure:"small_file_threshold"` // 小文件优化的阈值（字节）
	BlockSize          uint64 `json:"block_size" mapstructure:"block_size"`                     // 数据块的大小
}
