package core

import (
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Namespace 命名空间
// 所有操作都应该是原子的
type Namespace struct {
	sync.RWMutex                 // 读写锁，保护 Namespace 内部数据的并发访问安全。
	Root           *Inode        // 根目录的 Inode 指针。
	InodeIDGen     atomic.Uint64 // 用于生成全局唯一 Inode ID 的计数器，其状态也必须通过 Raft 同步。
	FileSystemName string        // 文件系统名称可以理解为命名空间。可以存在多个命名空间。
}

// NewNamespace 创建并初始化一个新的 Namespace 实例。
// 这个函数会在系统启动时被调用，用于构建元数据的初始状态。
func NewNamespace(fsname string, createTime time.Time) *Namespace {
	// 初始化根目录 ("/")
	rootInode := &Inode{
		ID:         RootInodeID, // 根 Inode ID 通常约定为 1
		Parent:     nil,         // 根没有父节点
		Name:       "/",
		Type:       InodeTypeVolume,
		CreateTime: createTime,
		ModifyTime: createTime,
		Children:   make(map[string]*Inode),
	}
	// 在很多实现中，根节点的父节点会指向它自己，这可以简化某些路径解析算法。
	rootInode.Parent = rootInode

	return &Namespace{
		Root:           rootInode,
		FileSystemName: fsname,
	}
}

// GetInodeByPath 根据给定的路径查找并返回对应的 Inode。
// 此方法移除了顶层 Namespace 锁，依赖于每个 Inode 自身的锁进行并发控制，以提高性能。
func (ns *Namespace) GetInodeByPath(path string) (*Inode, error) {
	current := ns.Root
	// 使用 filepath.Clean 来规范化路径，例如将 "/a//b" 转换为 "/a/b"
	cleanedPath := filepath.Clean(path)
	if cleanedPath == "/" {
		return current, nil
	}

	// 移除前导斜杠后按 "/" 分割
	components := strings.Split(strings.TrimPrefix(cleanedPath, "/"), "/")

	for _, component := range components {
		current.RLock()
		// 在继续之前，我们必须检查当前的 inode 是否是一个目录。
		if !current.IsDirectory() {
			current.RUnlock()
			return nil, ErrNotDirectory
		}

		child, ok := current.Children[component]
		current.RUnlock()

		if !ok {
			return nil, ErrPathNotExist
		}
		current = child
	}

	return current, nil
}

// ListDirectory 列出指定目录下的所有子 Inode。
func (ns *Namespace) ListDirectory(path string) ([]*Inode, error) {
	dirInode, err := ns.GetInodeByPath(path)
	if err != nil {
		return nil, err
	}

	dirInode.RLock()
	defer dirInode.RUnlock()

	if !dirInode.IsDirectory() {
		return nil, ErrNotDirectory
	}

	children := make([]*Inode, 0, len(dirInode.Children))
	for _, child := range dirInode.Children {
		children = append(children, child)
	}

	return children, nil
}

// CreateDirectory 在 Namespace 中创建一个新目录
func (ns *Namespace) CreateDirectory(path string, createTime, modifyTime time.Time) error {
	parentPath := filepath.Dir(path)
	dirName := filepath.Base(path)

	parentInode, err := ns.GetInodeByPath(parentPath)
	if err != nil {
		return err
	}

	parentInode.Lock()
	defer parentInode.Unlock()

	if !parentInode.IsDirectory() {
		return ErrNotDirectory
	}

	if _, exists := parentInode.Children[dirName]; exists {
		return ErrPathExist
	}

	newInode := &Inode{
		ID:         ns.InodeIDGen.Add(1),
		Type:       InodeTypeDirectory,
		Name:       dirName,
		Parent:     parentInode,
		CreateTime: createTime,
		ModifyTime: createTime, // 创建时，修改时间与创建时间相同
		Children:   make(map[string]*Inode),
	}

	parentInode.Children[dirName] = newInode
	parentInode.ModifyTime = modifyTime

	return nil
}

// CreateFile 在 Namespace 中创建一个新文件
func (ns *Namespace) CreateFile(path string, createTime, modifyTime time.Time) error {
	parentPath := filepath.Dir(path)
	fileName := filepath.Base(path)

	parentInode, err := ns.GetInodeByPath(parentPath)
	if err != nil {
		return err
	}

	parentInode.Lock()
	defer parentInode.Unlock()

	if !parentInode.IsDirectory() {
		return ErrNotDirectory
	}

	if _, exists := parentInode.Children[fileName]; exists {
		return ErrPathExist
	}

	newInode := &Inode{
		ID:         ns.InodeIDGen.Add(1),
		Type:       InodeTypeFile,
		Name:       fileName,
		Parent:     parentInode,
		CreateTime: createTime,
		ModifyTime: createTime, // 创建时，修改时间与创建时间相同
		Blocks:     nil,        // 最初没有块
		InlineData: nil,        // 最初没有内联数据
	}

	parentInode.Children[fileName] = newInode
	parentInode.ModifyTime = modifyTime

	return nil
}

// DeleteFileOrDir 删除指定路径的文件或空目录。
func (ns *Namespace) DeleteFileOrDir(path string, deleteTime time.Time) (*Inode, error) {
	parentPath := filepath.Dir(path)
	baseName := filepath.Base(path)

	parentInode, err := ns.GetInodeByPath(parentPath)
	if err != nil {
		return nil, err
	}

	parentInode.Lock()
	defer parentInode.Unlock()

	targetInode, ok := parentInode.Children[baseName]
	if !ok {
		return nil, ErrPathNotExist
	}

	targetInode.RLock()
	isDir := targetInode.IsDirectory()
	childCount := len(targetInode.Children)
	targetInode.RUnlock()

	if isDir && childCount > 0 {
		return nil, ErrNotEmpty
	}

	delete(parentInode.Children, baseName)
	parentInode.ModifyTime = deleteTime
	targetInode.Parent = nil // 断开与父节点的链接

	return targetInode, nil
}

// DeleteDirectoryRecursive 递归删除目录及其所有子目录和文件
// 返回被删除的所有Inode的数组
func (ns *Namespace) DeleteDirectoryRecursive(path string, deleteTime time.Time) ([]*Inode, error) {
	// 获取要删除的目录或文件
	rootInode, err := ns.GetInodeByPath(path)
	if err != nil {
		return nil, err
	}

	// 存储所有被删除的Inode
	var deletedInodes []*Inode

	// 递归删除函数
	var deleteRecursive func(inode *Inode, currentPath string) error
	deleteRecursive = func(inode *Inode, currentPath string) error {
		// 先删除子节点
		if inode.IsDirectory() {
			// 复制子节点列表，避免在遍历时修改map
			inode.RLock()
			children := make([]*Inode, 0, len(inode.Children))
			childNames := make([]string, 0, len(inode.Children))
			for name, child := range inode.Children {
				children = append(children, child)
				childNames = append(childNames, name)
			}
			inode.RUnlock()

			// 递归删除子节点
			for i, child := range children {
				childPath := currentPath
				if childPath == "/" {
					childPath = "/" + childNames[i]
				} else {
					childPath = currentPath + "/" + childNames[i]
				}
				if err := deleteRecursive(child, childPath); err != nil {
					return err
				}
			}
		}

		// 删除当前节点
		parentPath := filepath.Dir(currentPath)
		baseName := filepath.Base(currentPath)

		parentInode, err := ns.GetInodeByPath(parentPath)
		if err != nil {
			return err
		}

		parentInode.Lock()
		defer parentInode.Unlock()

		// 再次验证节点是否存在（可能被其他操作删除）
		if _, exists := parentInode.Children[baseName]; !exists {
			return nil // 节点已不存在，跳过
		}

		// 从父目录中删除
		delete(parentInode.Children, baseName)
		parentInode.ModifyTime = deleteTime

		// 断开与父节点的链接
		inode.Parent = nil

		// 将当前节点添加到删除列表
		deletedInodes = append(deletedInodes, inode)

		return nil
	}

	// 开始递归删除
	if err := deleteRecursive(rootInode, path); err != nil {
		return nil, err
	}

	return deletedInodes, nil
}
