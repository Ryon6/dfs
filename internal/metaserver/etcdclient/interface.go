package etcdclient

import (
	"context"

	clientv3 "go.etcd.io/etcd/client/v3"

	"minfs/internal/metaserver/types"
)

const DefaultLeaseTTL = 30

// NodeInfo 表示节点信息
type NodeInfo struct {
	ID      string `json:"id"`
	Address string `json:"address"`
}

// LeaderInfo 表示 leader 信息
type LeaderInfo struct {
	ID      string `json:"id"`
	Address string `json:"address"`
}

// MetaServerInfo 表示 metaserver 信息
type MetaServerInfo struct {
	ID       string `json:"id"`
	Address  string `json:"address"`
	IsLeader bool   `json:"is_leader"`
}

// EtcdClientInterface 定义了与 etcd 交互的接口
type EtcdClientInterface interface {
	// RegisterNode 注册节点到 etcd
	// key 格式为 metaserver/{ID}
	RegisterNode(ctx context.Context, nodeInfo NodeInfo, leaseTTL int64) (clientv3.LeaseID, error)

	// UnregisterNode 从 etcd 中注销节点
	UnregisterNode(ctx context.Context, nodeID string) error

	// RegisterLeader 注册 leader 到 etcd
	// key 格式为 metaserver/leader
	RegisterLeader(ctx context.Context, leaderInfo LeaderInfo, leaseTTL int64) (clientv3.LeaseID, error)

	// UnregisterLeader 从 etcd 中注销 leader
	UnregisterLeader(ctx context.Context) error

	// GetAllDataServers 获取所有活跃的 dataserver 信息
	GetAllDataServers(ctx context.Context) (map[string]*types.DataServerInfo, error)

	// GetAllMetaServers 获取所有活跃的 metaserver 信息
	GetAllMetaServers(ctx context.Context) ([]*MetaServerInfo, error)

	// WatchLeader 监控 leader 键的变化
	WatchLeader(ctx context.Context) clientv3.WatchChan

	// WatchDataServer 监控 dataserver 键的变化
	WatchDataServer(ctx context.Context) clientv3.WatchChan

	// KeepAlive 续租
	KeepAlive(ctx context.Context, leaseID clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error)

	// Close 关闭 etcd 客户端连接
	Close() error
}
