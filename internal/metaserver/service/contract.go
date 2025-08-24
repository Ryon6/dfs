package service

import (
	"errors"
	"minfs/internal/metaserver/types"
)

type Command types.Command
type CreateFileCommand types.CreateFileCommand
type CreateDirectoryCommand types.CreateDirectoryCommand
type DeleteFileOrDirCommand types.DeleteFileOrDirCommand
type WriteCommitCommand types.WriteCommitCommand
type UpdateDataServersCommand types.UpdateDataServersCommand

const (
	CommandCreateFile        = types.CommandCreateFile
	CommandCreateDirectory   = types.CommandCreateDirectory
	CommandDeleteFileOrDir   = types.CommandDeleteFileOrDir
	CommandWriteCommit       = types.CommandWriteCommit
	CommandUpdateDataServers = types.CommandUpdateDataServers
)

var (
	ErrInvalidPathFormat = errors.New("无效的路径格式")
)
