package raft

import (
	"encoding/json"
	"io"
	"minfs/pkg/logger"

	"github.com/hashicorp/raft"
)

// FSM 实现 hashicorp/raft 的有限状态机接口
type FSM struct {
	applier StateMachineApplier
	applog  logger.Logger
}

// NewFSM 创建新的FSM实例
func NewFSM(applier StateMachineApplier, applog logger.Logger) *FSM {
	return &FSM{
		applier: applier,
		applog:  applog.With(logger.String("component", "raft-fsm")),
	}
}

// Apply 实现 raft.FSM 接口
// 当Raft确认一条日志后会调用此方法
func (fsm *FSM) Apply(log *raft.Log) any {
	// 反序列化命令
	var cmd Command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return err
	}

	applog := fsm.applog.With(
		logger.String("method", "Apply"),
		logger.Int("command_type", int(cmd.Type)),
	)
	switch cmd.Type {
	case CommandCreateNamespace:
		var createCmd CreateNamespaceCommand
		if err := json.Unmarshal(cmd.Payload, &createCmd); err != nil {
			applog.Error("解析CreateNamespaceCommand失败", logger.Error(err))
			return err
		}

		applog.Info("应用CreateNamespaceCommand", logger.String("namespace", createCmd.Namespace))
		return fsm.applier.ApplyCreateNamespaceCommand(&createCmd)

	case CommandCreateFile:
		var createCmd CreateFileCommand
		if err := json.Unmarshal(cmd.Payload, &createCmd); err != nil {
			applog.Error("解析CreateFileCommand失败", logger.Error(err))
			return err
		}

		applog.Info("应用CreateFileCommand", logger.String("path", createCmd.Path))
		return fsm.applier.ApplyCreateFileCommand(&createCmd)

	case CommandCreateDirectory:
		var createDirCmd CreateDirectoryCommand
		if err := json.Unmarshal(cmd.Payload, &createDirCmd); err != nil {
			applog.Error("解析CreateDirectoryCommand失败", logger.Error(err))
			return err
		}

		applog.Info("应用CreateDirectoryCommand", logger.String("path", createDirCmd.Path))
		return fsm.applier.ApplyCreateDirectoryCommand(&createDirCmd)

	case CommandDeleteFileOrDir:
		var deleteCmd DeleteFileOrDirCommand
		if err := json.Unmarshal(cmd.Payload, &deleteCmd); err != nil {
			applog.Error("解析DeleteFileOrDirCommand失败", logger.Error(err))
			return err
		}

		applog.Info("应用DeleteFileOrDirCommand", logger.String("path", deleteCmd.Path), logger.Bool("recursive", deleteCmd.Recursive))
		return fsm.applier.ApplyDeleteFileOrDirCommand(&deleteCmd)

	case CommandWriteCommit:
		var writeCommitCmd WriteCommitCommand
		if err := json.Unmarshal(cmd.Payload, &writeCommitCmd); err != nil {
			applog.Error("解析WriteCommitCommand失败", logger.Error(err))
			return err
		}

		applog.Info("应用WriteCommitCommand",
			logger.String("path", writeCommitCmd.Path),
			logger.Int("commitblocks", len(writeCommitCmd.CommitBlocks)),
		)
		return fsm.applier.ApplyWriteCommitCommand(&writeCommitCmd)

	case CommandUpdateDataServers:
		var updateCmd UpdateDataServersCommand
		if err := json.Unmarshal(cmd.Payload, &updateCmd); err != nil {
			applog.Error("解析UpdateDataServersCommand失败", logger.Error(err))
			return err
		}
		applog.Info("应用UpdateDataServersCommand", logger.Int("active_servers", len(updateCmd.ActiveServers)))
		return fsm.applier.ApplyUpdateDataServersCommand(&updateCmd)

	case CommandAddReplica:
		var addReplicaCmd AddReplicaCommand
		if err := json.Unmarshal(cmd.Payload, &addReplicaCmd); err != nil {
			applog.Error("解析AddReplicaCommand失败", logger.Error(err))
			return err
		}
		applog.Info("应用AddReplicaCommand", logger.Int("replicas_len", len(addReplicaCmd.Replicas)))
		return fsm.applier.ApplyAddReplicaCommand(&addReplicaCmd)

	case CommandWriteSmallFile:
		var writeSmallFIleCmd WriteSmallFileCommand
		if err := json.Unmarshal(cmd.Payload, &writeSmallFIleCmd); err != nil {
			applog.Error("解析WriteSmallFileCommand失败", logger.Error(err))
			return err
		}
		applog.Info("应用WriteSmallFileCommand", logger.String("path", writeSmallFIleCmd.Path), logger.Int("data_size", len(writeSmallFIleCmd.Data)))
		return fsm.applier.ApplyWriteSmallFileCommand(&writeSmallFIleCmd)

	default:
		return ErrUnknownCommand
	}
}

// Snapshot 实现 raft.FSM 接口
// 返回用于创建快照的对象
func (fsm *FSM) Snapshot() (raft.FSMSnapshot, error) {
	applog := fsm.applog.With(logger.String("method", "Snapshot"))
	// 调用 applier 获取快照数据
	data, err := fsm.applier.SaveSnapshot()
	if err != nil {
		applog.Error("保存快照失败", logger.Error(err))
		return nil, err
	}

	applog.Info("保存快照成功", logger.Int("data_size", len(data)))
	return &fsmSnapshot{data: data}, nil
}

// Restore 实现 raft.FSM 接口
// 从快照中恢复状态
func (fsm *FSM) Restore(reader io.ReadCloser) error {
	applog := fsm.applog.With(logger.String("method", "Restore"))
	// 确保在方法结束时关闭 reader
	defer reader.Close()

	// 从 reader 中读取所有数据
	data, err := io.ReadAll(reader)
	if err != nil {
		applog.Error("从快照读取数据失败", logger.Error(err))
		return err
	}

	// 调用 applier 从快照恢复状态
	if err := fsm.applier.RestoreFromSnapshot(data); err != nil {
		applog.Error("从快照恢复状态失败", logger.Error(err))
		return err
	}

	applog.Info("从快照恢复状态成功", logger.Int("data_size", len(data)))
	return nil
}

// fsmSnapshot 实现 raft.FSMSnapshot 接口
type fsmSnapshot struct {
	data []byte
}

// Persist 实现 raft.FSMSnapshot 接口
func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	// 将快照数据写入 sink
	if _, err := sink.Write(s.data); err != nil {
		// 如果写入失败，确保关闭 sink 并返回错误
		sink.Close()
		return err
	}
	// 写入成功后关闭 sink
	return sink.Close()
}

// Release 实现 raft.FSMSnapshot 接口
func (s *fsmSnapshot) Release() {
	// 在这个实现中，数据存储在内存中，由GC管理，所以不需要额外操作
}
