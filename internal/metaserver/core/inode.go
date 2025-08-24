package core

import (
	"minfs/internal/metaserver/types"
	"sync"
	"time"
)

// 重新导出基础类型
type InodeType = types.InodeType
type BlockID = types.BlockID

const (
	InodeTypeVolume    = types.InodeTypeVolume
	InodeTypeFile      = types.InodeTypeFile
	InodeTypeDirectory = types.InodeTypeDirectory
)

const (
	RootInodeID          uint64 = 1
	DefaultSmallFileSize        = 1024        // 小文件的默认大小限制，超过此大小则不使用内联数据。默认值为 1KB。
	DefaultBlockSize            = 1024 * 1024 // 默认数据块大小，通常为 1MB。
)

type Inode struct {
	sync.RWMutex // 嵌入读写锁，用于保护此 Inode 内部所有字段的并发访问安全。

	// --- 通用属性 (文件和目录共有) ---
	ID         uint64    // 全局唯一的 Inode ID，由 Raft 状态机原子地分配。
	Type       InodeType // Inode 的类型，文件或目录。
	Size       uint64    // 文件大小（字节）。对于目录，Size 通常为零。
	Name       string    // Inode 的名称，目录或文件名。
	Parent     *Inode    // 指向父目录的指针。根目录的 Parent 指向其自身。
	CreateTime time.Time // Inode 创建时间。
	ModifyTime time.Time // Inode 最后修改时间。
	// DeletedTime time.Time // 逻辑删除时间戳。零值 (IsZero) 表示该 Inode 未被删除。

	// --- 目录特有属性 ---
	Children map[string]*Inode // 目录的子 Inode 映射，键为子 Inode 名称，值为子 Inode 指针。

	// --- 文件特有属性 ---
	Blocks     []BlockID // 文件数据块的列表，按顺序存储文件内容
	InlineData []byte    // 小文件的内联数据，直接存储在 Inode 中，避免额外的块查找开销。
}

// IsDirectory 检查 Inode 是否为目录类型。
func (i *Inode) IsDirectory() bool {
	return (i.Type == InodeTypeDirectory || i.Type == InodeTypeVolume)
}

// IsFile 检查 Inode 是否为文件类型。
func (i *Inode) IsFile() bool {
	return i.Type == InodeTypeFile
}

// IsSmallFile 检查 Inode 是否为小文件。
func (i *Inode) IsSmallFile() bool {
	return i.Type == InodeTypeFile && len(i.InlineData) > 0 && len(i.Blocks) == 0
}
