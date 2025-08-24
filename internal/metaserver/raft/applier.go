package raft

import (
	"minfs/internal/metaserver/types"
)

// 重新导出类型，保持API兼容性
type Command = types.Command
type CommandType = types.CommandType
type ApplyFuture = types.ApplyFuture
type CreateNamespaceCommand = types.CreateNamespaceCommand
type CreateFileCommand = types.CreateFileCommand
type CreateDirectoryCommand = types.CreateDirectoryCommand
type DeleteFileOrDirCommand = types.DeleteFileOrDirCommand
type WriteCommitCommand = types.WriteCommitCommand
type UpdateDataServersCommand = types.UpdateDataServersCommand
type AddReplicaCommand = types.AddReplicaCommand
type WriteSmallFileCommand = types.WriteSmallFileCommand
type StateMachineApplier = types.StateMachineApplier
type CommitBlock = types.CommitBlock
type FileAttr = types.FileAttr
type ReadPlan = types.ReadPlan
type ClusterInfo = types.ClusterInfo

// type AddReplicaCommand = types.AddReplicaCommand

// 常量重新导出
const (
	CommandCreateNamespace   = types.CommandCreateNamespace
	CommandCreateFile        = types.CommandCreateFile
	CommandCreateDirectory   = types.CommandCreateDirectory
	CommandDeleteFileOrDir   = types.CommandDeleteFileOrDir
	CommandWriteCommit       = types.CommandWriteCommit
	CommandUpdateDataServers = types.CommandUpdateDataServers
	CommandAddReplica        = types.CommandAddReplica
	CommandWriteSmallFile    = types.CommandWriteSmallFile
)
