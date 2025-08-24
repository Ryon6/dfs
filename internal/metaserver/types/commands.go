package types

import (
	"time"
)

// === Raft 指令类型定义 ===

type CommandType int

const (
	CommandCreateNamespace CommandType = iota
	CommandCreateFile
	CommandCreateDirectory
	CommandDeleteFileOrDir
	CommandWriteCommit
	CommandUpdateDataServers
	CommandAddReplica
	CommandWriteSmallFile
)

type Command struct {
	Type      CommandType `json:"type"`
	Timestamp time.Time   `json:"timestamp"`
	Payload   []byte      `json:"data"`
}

type CreateNamespaceCommand struct {
	Namespace  string    `json:"namespace"`
	CreateTime time.Time `json:"create_time"`
}

type CreateFileCommand struct {
	Namespace  string    `json:"namespace"`
	Path       string    `json:"path"`
	CreateTime time.Time `json:"create_time"`
	ModifyTime time.Time `json:"modify_time"`
}

type CreateDirectoryCommand struct {
	Namespace  string    `json:"namespace"`
	Path       string    `json:"path"`
	CreateTime time.Time `json:"create_time"`
	ModifyTime time.Time `json:"modify_time"`
}

type DeleteFileOrDirCommand struct {
	Namespace  string    `json:"namespace"`
	Path       string    `json:"path"`
	DeleteTime time.Time `json:"delete_time"`
	Recursive  bool      `json:"recursive"`
}

type WriteCommitCommand struct {
	Namespace    string        `json:"namespace"`
	Path         string        `json:"path"`
	CommitBlocks []CommitBlock `json:"commit_blocks"`
	CommitTime   time.Time     `json:"commit_time"`
}

type UpdateDataServersCommand struct {
	ActiveServers []*DataServerMetadata `json:"active_servers"`
	UpdateTime    time.Time             `json:"update_time"`
}

type AddReplicaCommand struct {
	Replicas []*ReplicaBlockInfo `json:"replicas"`
	AddTime  time.Time           `json:"add_time"`
}

type WriteSmallFileCommand struct {
	Namespace string    `json:"namespace"`
	Path      string    `json:"path"`
	Data      []byte    `json:"data"`
	WriteTime time.Time `json:"write_time"`
}

// === Apply通用返回结果 ===
type ApplyFuture struct {
	Error error
	Data  interface{}
}

// === 状态机应用接口 ===

// StateMachineApplier 定义状态机应用接口
// 这个接口连接一致性层和核心状态层
type StateMachineApplier interface {
	// 文件系统操作
	ApplyCreateNamespaceCommand(cmd *CreateNamespaceCommand) ApplyFuture
	ApplyCreateFileCommand(cmd *CreateFileCommand) ApplyFuture
	ApplyCreateDirectoryCommand(cmd *CreateDirectoryCommand) ApplyFuture
	ApplyDeleteFileOrDirCommand(cmd *DeleteFileOrDirCommand) ApplyFuture

	// 数据块操作
	ApplyWriteCommitCommand(cmd *WriteCommitCommand) ApplyFuture
	ApplyAddReplicaCommand(cmd *AddReplicaCommand) ApplyFuture
	ApplyWriteSmallFileCommand(cmd *WriteSmallFileCommand) ApplyFuture

	// 集群管理操作
	ApplyUpdateDataServersCommand(cmd *UpdateDataServersCommand) ApplyFuture

	// 状态查询 (只读操作，不经过Raft)
	GetFileAttr(namespace, path string) (*FileAttr, error)
	ListDirectory(namespace, path string) ([]*FileAttr, error)
	GetWritePlan(namespace, path string, size uint64) (*WritePlan, error)
	GetReadPlan(namespace, path string) (*ReadPlan, error)
	GetAllBlocks() []*BlockMetadata // 获取所有块的元数据

	// 状态存储与恢复
	SaveSnapshot() ([]byte, error)
	RestoreFromSnapshot(data []byte) error

	// 获取当前活跃的 DataServer 列表
	GetActiveDataServers() map[string]*DataServerMetadata
}
