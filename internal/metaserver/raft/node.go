package raft

import (
	"encoding/json"
	"fmt"
	"minfs/pkg/logger"
	"net"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb"
)

// RaftNodeInterface 定义Raft节点的接口
type RaftNodeInterface interface {
	// 生命周期管理
	Start() error
	Stop() error

	// 状态查询
	IsLeader() bool
	GetLeaderAddress() string

	// 命令提议
	Propose(cmd Command) ApplyFuture

	// 集群管理
	Join(nodeID, addr string) error
	Leave() error
	Remove(nodeID string) error

	// Leader 状态监控
	SetLeaderChangeCallback(callback func(isLeader bool))

	// 获取 Leader ID
	GetLeaderID() string
}

var _ RaftNodeInterface = (*RaftNode)(nil)

// ProposeResult 提议结果
type ProposeResult struct {
	Success bool        `json:"success"`
	Error   string      `json:"error,omitempty"`
	Data    interface{} `json:"data,omitempty"`
}

// RaftNode 封装hashicorp/raft的节点管理
type RaftNode struct {
	raft      *raft.Raft
	fsm       *FSM
	config    *RaftConfig
	transport raft.Transport
	logStore  raft.LogStore
	stable    raft.StableStore
	snapshots raft.SnapshotStore
	applog    logger.Logger

	// Leader 状态变化回调函数
	leaderChangeCallback func(isLeader bool)
}

type NodeConfig struct {
	ID      string `json:"id" mapstructure:"id"`
	Address string `json:"address" mapstructure:"address"`
}

// RaftConfig Raft配置
type RaftConfig struct {
	NodeID           string        `json:"node_id" mapstructure:"node_id"`
	RaftBindAddr     string        `json:"raft_bind_addr" mapstructure:"raft_bind_addr"`
	DataDir          string        `json:"data_dir" mapstructure:"data_dir"`
	Bootstrap        bool          `json:"bootstrap" mapstructure:"bootstrap"`
	HeartbeatTimeout time.Duration `json:"heartbeat_timeout" mapstructure:"heartbeat_timeout"`
	ElectionTimeout  time.Duration `json:"election_timeout" mapstructure:"election_timeout"`
	CommitTimeout    time.Duration `json:"commit_timeout" mapstructure:"commit_timeout"`
	MaxAppendEntries int           `json:"max_append_entries" mapstructure:"max_append_entries"`
	FollowerNodes    []NodeConfig  `json:"follower_nodes" mapstructure:"follower_nodes"`
}

// NewRaftNode 创建新的Raft节点
func NewRaftNode(config *RaftConfig, applier StateMachineApplier, applog logger.Logger) (*RaftNode, error) {
	// 1. 创建 logger
	applog = applog.With(logger.String("component", "raft-node"))
	raftLogger := logger.NewHCLogAdapter(applog)

	// 2. 设置Raft配置
	raftConfig := raft.DefaultConfig()
	raftConfig.LocalID = raft.ServerID(config.NodeID)
	raftConfig.HeartbeatTimeout = config.HeartbeatTimeout
	raftConfig.ElectionTimeout = config.ElectionTimeout
	raftConfig.CommitTimeout = config.CommitTimeout
	raftConfig.MaxAppendEntries = config.MaxAppendEntries
	raftConfig.Logger = raftLogger

	// 3. 创建FSM
	fsm := NewFSM(applier, applog)

	// 4. 创建Transport
	addr, err := net.ResolveTCPAddr("tcp", config.RaftBindAddr)
	if err != nil {
		return nil, err
	}
	transport, err := raft.NewTCPTransportWithLogger(config.RaftBindAddr, addr, 3, 10*time.Second, raftLogger)
	if err != nil {
		return nil, err
	}

	// 5. 创建SnapshotStore
	snapshotStore, err := raft.NewFileSnapshotStoreWithLogger(filepath.Join(config.DataDir, "snapshots"), 2, raftLogger)
	if err != nil {
		return nil, err
	}

	// 6. 创建LogStore和StableStore
	boltDB, err := raftboltdb.NewBoltStore(filepath.Join(config.DataDir, "raft.db"))
	if err != nil {
		return nil, err
	}

	// 7. 初始化Raft实例
	r, err := raft.NewRaft(raftConfig, fsm, boltDB, boltDB, snapshotStore, transport)
	if err != nil {
		return nil, err
	}

	rn := &RaftNode{
		raft:      r,
		fsm:       fsm,
		config:    config,
		transport: transport,
		logStore:  boltDB,
		stable:    boltDB,
		snapshots: snapshotStore,
		applog:    applog,
	}

	applog.Info("RaftNode创建成功", logger.String("node_id", config.NodeID), logger.String("bind_addr", config.RaftBindAddr))
	return rn, nil
}

// Start 启动Raft节点
func (rn *RaftNode) Start() error {
	applog := rn.applog.With(logger.String("method", "Start"), logger.String("node_id", rn.config.NodeID), logger.String("bind_addr", rn.config.RaftBindAddr))
	if rn.config.Bootstrap {
		configuration := raft.Configuration{
			Servers: []raft.Server{
				{
					ID:      raft.ServerID(rn.config.NodeID),
					Address: rn.transport.LocalAddr(),
				},
			},
		}
		bootstrapFuture := rn.raft.BootstrapCluster(configuration)
		if err := bootstrapFuture.Error(); err != nil {
			applog.Error("Raft节点启动失败", logger.Error(err))
			return err
		}

		// 等待节点成为 Leader
		applog.Info("等待节点成为 Leader...")
		select {
		case isLeader := <-rn.raft.LeaderCh():
			if isLeader {
				applog.Info("节点已成为 Leader")
			} else {
				applog.Error("节点失去领导权")
				return fmt.Errorf("节点失去领导权")
			}
		case <-time.After(10 * time.Second):
			applog.Error("等待成为 Leader 超时")
			return fmt.Errorf("等待成为 Leader 超时")
		}

		if len(rn.config.FollowerNodes) > 0 {
			applog.Info("正在添加初始Follower节点", logger.Int("follower_count", len(rn.config.FollowerNodes)))
			for _, node := range rn.config.FollowerNodes {
				applog.Info("添加Follower节点", logger.String("follower_node_id", node.ID), logger.String("follower_node_id_address", node.Address))
				err := rn.Join(node.ID, node.Address)
				if err != nil {
					applog.Error("添加Follower节点失败", logger.Error(err))
				}
			}
		}
	}

	// 启动 leader 状态监控
	rn.monitorLeaderChange()

	applog.Info("RaftNode启动成功")
	return nil
}

// Stop 停止Raft节点
func (rn *RaftNode) Stop() error {
	shutdownFuture := rn.raft.Shutdown()
	rn.applog.Info("RaftNode停止", logger.String("node_id", rn.config.NodeID))
	return shutdownFuture.Error()
}

// IsLeader 检查当前节点是否为Leader
func (rn *RaftNode) IsLeader() bool {
	return rn.raft.State() == raft.Leader
}

// GetLeaderAddress 获取当前Leader地址
func (rn *RaftNode) GetLeaderAddress() string {
	return string(rn.raft.Leader())
}

// Propose 提议一个指令到Raft集群
func (rn *RaftNode) Propose(cmd Command) ApplyFuture {
	applog := rn.applog.With(logger.String("method", "Propose"), logger.Int("command_type", int(cmd.Type)), logger.String("node_id", rn.config.NodeID))
	if !rn.IsLeader() {
		return ApplyFuture{Error: ErrNotLeader}
	}

	// 序列化指令
	data, err := json.Marshal(cmd)
	if err != nil {
		applog.Error("指令序列化失败", logger.Error(err))
		return ApplyFuture{Error: err}
	}

	// 提交到Raft
	future := rn.raft.Apply(data, rn.config.CommitTimeout)
	if err := future.Error(); err != nil {
		applog.Error("Raft提议失败", logger.Error(err))
		return ApplyFuture{Error: err}
	}

	// 检查应用结果
	result := future.Response()
	if result == nil {
		applog.Error("Raft提议没有返回结果")
		return ApplyFuture{Error: fmt.Errorf("Raft提议没有返回结果")}
	}

	resultFuture, ok := result.(ApplyFuture)
	if !ok {
		applog.Error("Raft提议返回结果类型错误")
		return ApplyFuture{Error: fmt.Errorf("Raft提议返回结果类型错误")}
	}

	applog.Info("Raft提议成功")
	return resultFuture
}

// Join 加入已有的Raft集群
func (rn *RaftNode) Join(nodeID, addr string) error {
	applog := rn.applog.With(logger.String("method", "Join"), logger.String("node_id", rn.config.NodeID), logger.String("join_node_id", nodeID), logger.String("join_addr", addr))
	if !rn.IsLeader() {
		applog.Error("当前节点不是Leader，无法添加新节点")
		return ErrNotLeader
	}

	future := rn.raft.AddVoter(raft.ServerID(nodeID), raft.ServerAddress(addr), 0, 0)
	if err := future.Error(); err != nil {
		applog.Error("Raft节点加入集群失败", logger.Error(err), logger.String("join_node_id", nodeID), logger.String("join_addr", addr))
		return err
	}

	applog.Info("Raft节点加入集群成功", logger.String("join_node_id", nodeID), logger.String("join_addr", addr))
	return nil
}

// Leave 离开Raft集群
func (rn *RaftNode) Leave() error {
	applog := rn.applog.With(logger.String("method", "Leave"), logger.String("node_id", rn.config.NodeID))
	if !rn.IsLeader() {
		applog.Error("当前节点不是Leader，无法移除自己")
		return ErrNotLeader
	}

	future := rn.raft.RemoveServer(raft.ServerID(rn.config.NodeID), 0, 0)
	if err := future.Error(); err != nil {
		applog.Error("Raft节点离开集群失败", logger.Error(err))
		return err
	}

	applog.Info("Raft节点离开集群成功")
	return nil
}

// Remove 从Raft集群中移除节点
func (rn *RaftNode) Remove(nodeID string) error {
	applog := rn.applog.With(logger.String("method", "Remove"), logger.String("node_id", rn.config.NodeID), logger.String("remove_node_id", nodeID))
	if !rn.IsLeader() {
		applog.Error("当前节点不是Leader，无法移除节点")
		return ErrNotLeader
	}

	future := rn.raft.RemoveServer(raft.ServerID(nodeID), 0, 0)
	if err := future.Error(); err != nil {
		applog.Error("Raft节点移除失败", logger.Error(err), logger.String("remove_node_id", nodeID))
		return err
	}

	applog.Info("Raft节点移除成功", logger.String("remove_node_id", nodeID))
	return nil
}

// GetLeaderID 获取当前 leader 的 ID
func (rn *RaftNode) GetLeaderID() string {
	_, leaderID := rn.raft.LeaderWithID()
	return string(leaderID)
}

// SetLeaderChangeCallback 设置 leader 状态变化回调函数
func (rn *RaftNode) SetLeaderChangeCallback(callback func(isLeader bool)) {
	rn.leaderChangeCallback = callback
}

// monitorLeaderChange 监控 leader 状态变化
func (rn *RaftNode) monitorLeaderChange() {
	// 获取 leader 状态变化通道
	leaderCh := rn.raft.LeaderCh()

	// 启动 goroutine 监控 leader 状态变化
	go func() {
		for isLeader := range leaderCh {
			if rn.leaderChangeCallback != nil {
				rn.leaderChangeCallback(isLeader)
			}
		}
	}()
}
