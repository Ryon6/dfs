package types

import (
	"time"
)

// === 基础类型定义 ===

type InodeType uint8

const (
	InodeTypeVolume InodeType = iota
	InodeTypeFile
	InodeTypeDirectory
)

type BlockID string

// === 写入计划相关类型 ===

type WritePlanType int

const (
	WritePlanType_INLINE WritePlanType = iota
	WritePlanType_CHUNKED
)

// CommitBlock 定义提交的块信息
type CommitBlock struct {
	BlockID  BlockID           `json:"block_id"`
	Size     uint64            `json:"size"`
	Checksum uint32            `json:"checksum"`
	Replicas []*DataServerInfo `json:"replicas"`
}

type BlockWritePlan struct {
	BlockID  BlockID           `json:"block_id"` // 数据块的唯一标识符
	Offset   uint64            `json:"offset"`   // 数据块在申请写入大小中的偏移量
	Length   uint64            `json:"length"`   // 数据块的长度
	Replicas []*DataServerInfo `json:"replicas"` // 副本信息
}

type WritePlan struct {
	Type       WritePlanType    `json:"type"`
	Path       string           `json:"path"`
	BlockPlans []BlockWritePlan `json:"block_plans,omitempty"` // 分块写入时的块位置列表
}

type DeleteBlock struct {
	ID       BlockID
	Replicas []*DataServerInfo
}

type DeleteCommandResult struct {
	DeletedBlocks []*DeleteBlock `json:"deleted_blocks"`
}

// 返回给上层的payload
type UpdateDataServerCommandResult struct {
	BlocksToReplicate []*ReplicaBlockInfo // 需要增加副本的块目标列表
}

// 单个块的副本添加目标信息
type ReplicaBlockInfo struct {
	BlockID           BlockID
	SourceDataServer  DataServerInfo    // 源DataServer信息
	TargetDataServers []*DataServerInfo // 目标DataServer列表（用于新增副本）
}

// === 查询结果类型 ===

type FileAttr struct {
	Namespace   string    `json:"namespace"`
	Path        string    `json:"path"`
	Type        InodeType `json:"type"`
	Size        uint64    `json:"size"`
	CreateTime  time.Time `json:"create_time"`
	ModifyTime  time.Time `json:"modify_time"`
	IsSmallFile bool      `json:"is_small_file"`
	InlineData  []byte    `json:"inline_data,omitempty"`
}

type BlockReadPlan struct {
	BlockID  BlockID           `json:"block_id"`
	Replicas []*DataServerInfo `json:"replicas"`
}

type ReadPlan struct {
	Path           string          `json:"path"`
	FileSize       uint64          `json:"file_size"`
	IsSmallFile    bool            `json:"is_small_file"`
	InlineData     []byte          `json:"inline_data,omitempty"`      // 小文件则返回内联数据
	BlockReadPlans []BlockReadPlan `json:"block_read_plans,omitempty"` // 大文件则返回块读取计划
}

type ClusterInfo struct {
	MetaServers   []string          `json:"meta_servers"`
	DataServers   []*DataServerInfo `json:"data_servers"`
	LeaderAddress string            `json:"leader_address"`
	TotalBlocks   uint64            `json:"total_blocks"`
}
