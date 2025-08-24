package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"minfs/gen/metaserver"
	"minfs/internal/metaserver/core"
	"minfs/internal/metaserver/etcdclient"
	"minfs/internal/metaserver/raft"
	"minfs/internal/metaserver/server"
	"minfs/internal/metaserver/service"
	"minfs/pkg/config"
	"minfs/pkg/logger"

	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	// shutdownTimeout is the timeout for graceful shutdown
	shutdownTimeout = 10 * time.Second
)

// handleKeepAlive handles the keep alive responses for etcd leases
func handleKeepAlive(ctx context.Context, applog logger.Logger, keepAliveChan <-chan *clientv3.LeaseKeepAliveResponse, serverErrorChan chan<- error, leaseType string) {
	for {
		select {
		case resp, ok := <-keepAliveChan:
			if !ok {
				applog.Error(fmt.Sprintf("%s 租约续约通道已关闭", leaseType))
				// 通知主goroutine租约续约失败
				serverErrorChan <- fmt.Errorf("%s 租约续约通道已关闭", leaseType)
				return
			}
			if resp != nil {
				applog.Debug(fmt.Sprintf("%s 租约续约成功", leaseType), logger.Any("resp", resp))
			}
		case <-ctx.Done():
			applog.Info(fmt.Sprintf("上下文取消，停止 %s 租约续约", leaseType))
			return
		}
	}
}

// 启动参数
type StartParams struct {
	NodeID     string
	ConfigPath string
	FirstStart bool
}

// ServerConfig 服务器配置
type ServerConfig struct {
	Address string          `json:"address" mapstructure:"address"`
	Raft    raft.RaftConfig `json:"raft"`
}

// parseCommandLineArgs 解析命令行参数
func parseCommandLineArgs() StartParams {
	var (
		nodeID     = flag.String("node-id", "", "节点ID")
		configPath = flag.String("config", "configs", "配置文件路径")
		firstStart = flag.Bool("first-start", true, "是否为初次启动")
	)

	flag.Parse()

	// 验证必要参数
	if *nodeID == "" {
		log.Fatal("必须指定节点ID (-node-id)")
	}

	// 解析 join 地址列表

	return StartParams{
		NodeID:     *nodeID,
		ConfigPath: *configPath,
		FirstStart: *firstStart,
	}
}

// loadNodeConfig 加载节点配置
func loadNodeConfig(configPath, nodeID string, applog logger.Logger) (*ServerConfig, error) {
	applog.Info("Loading node config", logger.String("path", configPath), logger.String("node_id", nodeID))
	// 使用config包加载配置
	var nodeConfig ServerConfig
	err := config.LoadConfig(config.ConfigInput{
		Path: filepath.Join(configPath, "nodes"),
		Name: nodeID,
		Type: "yaml",
	}, &nodeConfig)

	applog.Info("Node config loaded", logger.Any("config", nodeConfig))
	if err != nil {
		return nil, fmt.Errorf("读取节点配置文件失败: %w", err)
	}

	return &nodeConfig, nil
}

// startServer 启动服务器
func startServer(ctx context.Context, params StartParams, serverCfg *ServerConfig, applog logger.Logger, serverErrorChan chan<- error) (*etcdclient.EtcdClient, *raft.RaftNode, *grpc.Server, error) {
	// 加载ETCD客户端配置
	var etcdCfg etcdclient.EtcdConfig
	err := config.LoadConfig(config.ConfigInput{
		Path: params.ConfigPath,
		Name: "etcd_client",
		Type: "yaml",
	}, &etcdCfg)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("加载ETCD配置失败: %w", err)
	}

	applog.Info("配置加载成功",
		logger.Any("etcd_endpoints", etcdCfg.Endpoints),
		logger.Any("节点ID", params.NodeID),
	)

	// 创建 etcd 客户端
	etcdClient, err := etcdclient.NewEtcdClient(&etcdCfg)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("创建 etcd 客户端失败: %w", err)
	}
	// 注意：不再使用 defer 关闭 etcdClient，调用者负责关闭

	applog.Info("etcd 客户端创建成功")

	// 注册节点到 etcd
	// ctx已从main函数传入
	nodeInfo := etcdclient.NodeInfo{
		ID:      serverCfg.Raft.NodeID,
		Address: serverCfg.Address,
	}

	// 如果是引导节点，则注册为 leader
	if serverCfg.Raft.Bootstrap {
		leaderInfo := etcdclient.LeaderInfo{
			ID:      serverCfg.Raft.NodeID,
			Address: serverCfg.Address,
		}
		leaderLeaseID, err := etcdClient.RegisterLeader(ctx, leaderInfo, etcdclient.DefaultLeaseTTL)
		if err != nil {
			etcdClient.Close()
			return nil, nil, nil, fmt.Errorf("注册 leader 失败: %w", err)
		}
		applog.Info("节点作为 leader 在 etcd 中注册成功")

		// 启动 leader 租约续约
		leaderKeepAliveChan, err := etcdClient.KeepAlive(ctx, leaderLeaseID)
		if err != nil {
			etcdClient.Close()
			return nil, nil, nil, fmt.Errorf("启动 leader 租约续约失败: %w", err)
		}

		// 在 goroutine 中处理 leader 租约续约响应
		go handleKeepAlive(ctx, applog, leaderKeepAliveChan, serverErrorChan, "leader")
	}

	// 使用默认的 lease TTL
	leaseID, err := etcdClient.RegisterNode(ctx, nodeInfo, etcdclient.DefaultLeaseTTL)
	if err != nil {
		etcdClient.Close()
		return nil, nil, nil, fmt.Errorf("注册节点失败: %w", err)
	}

	// 启动租约续约
	keepAliveChan, err := etcdClient.KeepAlive(ctx, leaseID)
	if err != nil {
		etcdClient.Close()
		return nil, nil, nil, fmt.Errorf("启动租约续约失败: %w", err)
	}

	// 在 goroutine 中处理续约响应
	go handleKeepAlive(ctx, applog, keepAliveChan, serverErrorChan, "node")

	applog.Info("节点注册成功", logger.Int("lease_id", int(leaseID)))

	// 创建状态机应用器
	var smCfg core.MetadataManagerConfig
	err = config.LoadConfig(config.ConfigInput{
		Path: params.ConfigPath,
		Name: "meta_manager",
		Type: "yaml",
	}, &smCfg)
	if err != nil {
		etcdClient.Close()
		return nil, nil, nil, fmt.Errorf("加载状态机配置失败: %w", err)
	}
	applog.Debug("状态机配置加载成功", logger.Any("config", smCfg))
	stateMachineApplier := core.NewMetadataManager(&smCfg, applog)

	// 创建 Raft 节点
	// Bootstrap 设置已经在 main 函数中处理

	raftNode, err := raft.NewRaftNode(&serverCfg.Raft, stateMachineApplier, applog)
	if err != nil {
		etcdClient.Close()
		return nil, nil, nil, fmt.Errorf("创建 Raft 节点失败: %w", err)
	}

	// 创建 MetaService
	metaService := service.NewMetaService(serverCfg.Address, raftNode, stateMachineApplier, etcdClient, applog)

	// 设置 leader 状态变化的回调函数
	raftNode.SetLeaderChangeCallback(metaService.HandleLeaderChange)

	// 启动 Raft 节点
	if err := raftNode.Start(); err != nil {
		etcdClient.Close()
		raftNode.Stop()
		return nil, nil, nil, fmt.Errorf("启动 Raft 节点失败: %w", err)
	}

	// 创建 HTTP 服务器
	httpServer := server.NewHTTPServer(metaService, applog)

	// 启动 gRPC 服务
	lis, err := net.Listen("tcp", serverCfg.Address)
	if err != nil {
		etcdClient.Close()
		raftNode.Stop()
		return nil, nil, nil, fmt.Errorf("监听失败: %w", err)
	}

	// 在生产环境中，应该使用安全的凭证
	grpcServer := grpc.NewServer(grpc.Creds(insecure.NewCredentials()))
	metaserver.RegisterMetaServerServiceServer(grpcServer, server.NewServer(metaService, applog))

	// 创建组合处理器
	combineHandler := server.NewCombineHandler(grpcServer, httpServer)

	applog.Info("服务器启动中", logger.String("address", serverCfg.Address))

	// 在 goroutine 中启动服务
	go func() {
		// 创建支持h2c的HTTP服务器
		h2s := &http.Server{
			Handler: h2c.NewHandler(combineHandler, &http2.Server{}),
		}

		// 启动HTTP服务器
		if err := h2s.Serve(lis); err != nil {
			applog.Error("服务启动失败", logger.Error(err))
			// 通知主goroutine服务器启动失败
			serverErrorChan <- fmt.Errorf("服务启动失败: %w", err)
		}
	}()

	metaService.StartDataServerWatcher() // 启动dataserver监控

	// 立即返回，不再阻塞
	return etcdClient, raftNode, grpcServer, nil
}

func main() {
	// 解析命令行参数
	params := parseCommandLineArgs()

	// 创建上下文
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 创建错误通道
	serverErrorChan := make(chan error, 1)

	// 加载日志配置
	var logcfg logger.LogConfig
	// 在日志系统初始化之前，我们只能使用标准日志
	err := config.LoadConfig(config.ConfigInput{
		Path: params.ConfigPath,
		Name: "log",
		Type: "yaml",
	}, &logcfg)
	if err != nil {
		log.Fatalf("加载日志配置失败: %v", err)
	}

	applog, err := logger.NewLogger(logcfg)
	if err != nil {
		log.Fatalf("创建日志器失败: %v", err)
	}

	// 根据启动模式加载节点配置
	applog.Info("正在加载节点配置", logger.String("节点ID", params.NodeID))

	serverCfg, err := loadNodeConfig(params.ConfigPath, params.NodeID, applog)
	if err != nil {
		applog.Fatal("加载节点配置失败", logger.Error(err))
	}

	// 如果不是初次启动，则将Bootstrap设置为false
	if !params.FirstStart {
		applog.Info("检测到非初次启动，将Bootstrap设置为false")
		serverCfg.Raft.Bootstrap = false
	}

	applog.Info("节点配置加载成功",
		logger.String("节点ID", serverCfg.Raft.NodeID),
		logger.String("节点地址", serverCfg.Address),
		logger.String("Raft地址", serverCfg.Raft.RaftBindAddr),
		logger.Bool("是否为引导节点", serverCfg.Raft.Bootstrap),
		logger.Bool("是否为初次启动", params.FirstStart),
	)

	// 启动服务器
	etcdClient, raftNode, grpcServer, err := startServer(ctx, params, serverCfg, applog, serverErrorChan)
	if err != nil {
		applog.Fatal("启动服务器失败", logger.Error(err))
	}

	// 创建一个 channel 来接收系统信号
	sigChan := make(chan os.Signal, 1)
	// 注册要接收的信号：SIGINT (Ctrl+C) 和 SIGTERM (termination signal)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	// 等待接收到信号或服务器错误
	select {
	case <-sigChan:
		applog.Info("接收到关闭信号，开始优雅关闭...")
	case err := <-serverErrorChan:
		applog.Error("服务器发生错误，开始优雅关闭...", logger.Error(err))
	}

	// 取消上下文以触发所有goroutine的关闭
	cancel()

	// 注销节点
	unregisterCtx, unregisterCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer unregisterCancel()
	if err := etcdClient.UnregisterNode(unregisterCtx, serverCfg.Raft.NodeID); err != nil {
		applog.Error("注销节点失败", logger.Error(err))
	} else {
		applog.Info("节点注销成功")
	}

	// 停止 Raft 节点
	if err := raftNode.Stop(); err != nil {
		applog.Error("停止 Raft 节点失败", logger.Error(err))
	} else {
		applog.Info("Raft 节点停止成功")
	}

	// 停止服务
	grpcServer.GracefulStop()
	applog.Info("gRPC 服务器优雅关闭完成")

	// 关闭 etcd 客户端
	if err := etcdClient.Close(); err != nil {
		applog.Error("关闭 etcd 客户端失败", logger.Error(err))
	} else {
		applog.Info("etcd 客户端关闭完成")
	}

	applog.Info("服务器优雅关闭完成")
}
