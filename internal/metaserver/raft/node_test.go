package raft

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"minfs/internal/metaserver/types"
	"minfs/pkg/logger"

	"github.com/stretchr/testify/require"
)

// mockStateMachineApplier is a mock implementation of the StateMachineApplier interface.
type mockStateMachineApplier struct {
	mu          sync.Mutex
	lastApplied *Command
	applyCalled bool
}

func (m *mockStateMachineApplier) apply(cmd Command) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastApplied = &cmd
	m.applyCalled = true
}

func (m *mockStateMachineApplier) GetApplied() (Command, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lastApplied == nil {
		return Command{}, false
	}
	return *m.lastApplied, m.applyCalled
}

// Stubs for StateMachineApplier interface
func (m *mockStateMachineApplier) ApplyCreateNamespaceCommand(cmd *types.CreateNamespaceCommand) ApplyFuture {
	b, _ := json.Marshal(cmd)
	m.apply(Command{Type: CommandCreateNamespace, Payload: b})
	return ApplyFuture{Error: nil}
}

func (m *mockStateMachineApplier) ApplyCreateFileCommand(cmd *types.CreateFileCommand) ApplyFuture {
	b, _ := json.Marshal(cmd)
	m.apply(Command{Type: CommandCreateFile, Payload: b})
	return ApplyFuture{Error: nil}
}
func (m *mockStateMachineApplier) ApplyCreateDirectoryCommand(cmd *types.CreateDirectoryCommand) ApplyFuture {
	b, _ := json.Marshal(cmd)
	m.apply(Command{Type: CommandCreateDirectory, Payload: b})
	return ApplyFuture{Error: nil}
}
func (m *mockStateMachineApplier) ApplyDeleteFileOrDirCommand(cmd *types.DeleteFileOrDirCommand) ApplyFuture {
	b, _ := json.Marshal(cmd)
	m.apply(Command{Type: CommandDeleteFileOrDir, Payload: b})
	return ApplyFuture{Error: nil}
}
func (m *mockStateMachineApplier) ApplyWriteCommitCommand(cmd *types.WriteCommitCommand) ApplyFuture {
	b, _ := json.Marshal(cmd)
	m.apply(Command{Type: CommandWriteCommit, Payload: b})
	return ApplyFuture{Error: nil}
}
func (m *mockStateMachineApplier) ApplyUpdateDataServersCommand(cmd *types.UpdateDataServersCommand) ApplyFuture {
	b, _ := json.Marshal(cmd)
	m.apply(Command{Type: CommandUpdateDataServers, Payload: b})
	return ApplyFuture{Error: nil}
}
func (m *mockStateMachineApplier) ApplyAddReplicaCommand(cmd *types.AddReplicaCommand) ApplyFuture {
	b, _ := json.Marshal(cmd)
	m.apply(Command{Type: CommandAddReplica, Payload: b})
	return ApplyFuture{Error: nil}
}
func (m *mockStateMachineApplier) ApplyWriteSmallFileCommand(cmd *types.WriteSmallFileCommand) ApplyFuture {
	b, _ := json.Marshal(cmd)
	m.apply(Command{Type: CommandWriteSmallFile, Payload: b})
	return ApplyFuture{Error: nil}
}
func (m *mockStateMachineApplier) GetFileAttr(namespace, path string) (*types.FileAttr, error) {
	return nil, nil
}
func (m *mockStateMachineApplier) ListDirectory(namespace, path string) ([]*types.FileAttr, error) {
	return nil, nil
}
func (m *mockStateMachineApplier) GetWritePlan(namespace, path string, size uint64) (*types.WritePlan, error) {
	return nil, nil
}
func (m *mockStateMachineApplier) GetReadPlan(namespace, path string) (*types.ReadPlan, error) {
	return nil, nil
}
func (m *mockStateMachineApplier) GetClusterInfo() (*types.ClusterInfo, error) {
	return nil, nil
}
func (m *mockStateMachineApplier) SaveSnapshot() ([]byte, error) {
	return nil, nil
}
func (m *mockStateMachineApplier) RestoreFromSnapshot(data []byte) error {
	return nil
}
func (m *mockStateMachineApplier) GetActiveDataServers() map[string]*types.DataServerMetadata {
	return nil
}
func (m *mockStateMachineApplier) GetAllBlocks() []*types.BlockMetadata {
	return nil
}

// Helper function to get a free port.
func getFreePort() (int, error) {
	addr, err := net.ResolveTCPAddr("tcp", "localhost:0")
	if err != nil {
		return 0, err
	}
	l, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func TestRaftCluster(t *testing.T) {
	// 1. Setup 3-node cluster configuration
	var nodes []*RaftNode
	var appliers []*mockStateMachineApplier
	var configs []*RaftConfig

	for i := 0; i < 3; i++ {
		port, err := getFreePort()
		require.NoError(t, err)

		dataDir, err := os.MkdirTemp("", fmt.Sprintf("raft-test-%d", i))
		require.NoError(t, err)

		t.Cleanup(func() {
			os.RemoveAll(dataDir)
		})

		config := &RaftConfig{
			NodeID:           fmt.Sprintf("node-%d", i),
			RaftBindAddr:     fmt.Sprintf("127.0.0.1:%d", port),
			DataDir:          dataDir,
			Bootstrap:        i == 0, // First node is the bootstrap node
			HeartbeatTimeout: 1000 * time.Millisecond,
			ElectionTimeout:  1000 * time.Millisecond,
			CommitTimeout:    1000 * time.Millisecond,
			MaxAppendEntries: 100,
		}
		configs = append(configs, config)

		applier := &mockStateMachineApplier{}
		appliers = append(appliers, applier)

		logcfg := logger.DefaultConfig()
		zapLogger, _ := logger.NewLogger(logcfg)
		node, err := NewRaftNode(config, applier, zapLogger)
		require.NoError(t, err)
		nodes = append(nodes, node)
	}

	// Cleanup: Stop all nodes
	t.Cleanup(func() {
		for _, node := range nodes {
			_ = node.Stop()
		}
	})

	// 2. Form the cluster
	// Start the first (bootstrap) node
	err := nodes[0].Start()
	require.NoError(t, err)

	// Wait for the first node to become leader
	require.Eventually(t, func() bool {
		return nodes[0].IsLeader()
	}, 5*time.Second, 100*time.Millisecond, "node 0 should become leader")

	// Start the other two nodes
	for i := 1; i < 3; i++ {
		err := nodes[i].Start()
		require.NoError(t, err)
	}

	// Join the other nodes to the cluster
	leader := nodes[0]
	for i := 1; i < 3; i++ {
		err := leader.Join(configs[i].NodeID, configs[i].RaftBindAddr)
		require.NoError(t, err)
	}
	log.Printf("raft集群形成，Leader节点NodeID: %s", leader.config.NodeID)

	// Verify cluster has a stable leader
	var finalLeader *RaftNode
	require.Eventually(t, func() bool {
		leaderCount := 0
		for _, node := range nodes {
			if node.IsLeader() {
				leaderCount++
				finalLeader = node
			}
		}
		return leaderCount == 1
	}, 10*time.Second, 200*time.Millisecond, "a single leader should be elected")
	require.NotNil(t, finalLeader, "leader should not be nil")

	// 3. Propose a command and verify application
	testCmd := Command{
		Type:    CommandCreateFile,
		Payload: json.RawMessage(`{"path":"/testfile"}`),
	}

	future := finalLeader.Propose(testCmd)
	require.NoError(t, future.Error)

	// 4. Assert that the command was applied on all appliers
	require.Eventually(t, func() bool {
		for _, applier := range appliers {
			appliedCmd, applied := applier.GetApplied()
			if !applied || appliedCmd.Type != testCmd.Type {
				return false
			}

			var appliedCreateCmd types.CreateFileCommand
			if err := json.Unmarshal(appliedCmd.Payload, &appliedCreateCmd); err != nil {
				return false
			}

			if appliedCreateCmd.Path != "/testfile" {
				return false
			}
		}
		return true
	}, 15*time.Second, 100*time.Millisecond, "command should be applied to all state machines")
}
