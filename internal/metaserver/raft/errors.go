package raft

import "errors"

var (
	ErrNotLeader       = errors.New("当前节点不是Leader")
	ErrUnknownCommand  = errors.New("未知的命令类型")
	ErrTimeout         = errors.New("raft提交超时")
	ErrClusterNotReady = errors.New("raft集群未准备好")
)
