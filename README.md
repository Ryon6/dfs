# 分布式文件系统 minFS

`minFS` 是一个受 Google GFS 论文启发而设计的、使用 Go 语言实现的轻量级分布式文件系统。项目旨在探索和实践分布式存储领域的核心概念，包括中心化元数据管理、数据分块、副本容错、以及客户端与存储节点的高效协同。

## 核心设计理念

- **中心化元数据服务 (MetaServer):** 系统的“大脑”，负责管理文件系统的命名空间、文件到数据块的映射以及集群节点的健康状态，通过 Raft 协议保证自身的高可用和强一致性。
- **数据与元数据分离:** `MetaServer` 不直接参与文件 I/O，客户端的数据流直接与数据存储节点 (`DataServer`) 交互，最大化数据吞吐量。
- **数据分块与副本:** 大文件被切分为固定大小的数据块 (Block)，每个块默认存储三个副本，分布在不同的 `DataServer` 上，以实现数据冗余和高可用。
- **客户端驱动:** 客户端 (`Client`) 扮演着积极协调者的角色，它从 `MetaServer` 获取元数据和写入/读取计划，并直接与 `DataServer` 进行数据传输和校验，分担了系统的部分复杂性。

## 系统架构

`minFS` 由三个核心模块组成：

 <!-- 建议替换为实际的架构图 -->

### 1. MetaServer (元数据服务器)

- **核心职责:** 高可用的、强一致性的元数据管理服务。
- **技术栈:** Go, `hashicorp/raft`, `raft-boltdb`, `etcd`, gRPC.
- **关键功能:**
  - **命名空间管理:** 在内存中维护文件系统的目录树 (Inode Tree)。
  - **块映射管理:** 维护 `BlockID -> [DataServer列表]` 的映射关系。
  - **小文件优化:** 对于小于阈值（如 1KB）的文件，其数据直接内联存储在 Inode 中，无需分配数据块。
  - **高可用:** 多个 `MetaServer` 实例组成 Raft 集群，保证元数据不丢失、服务不中断。
  - **节点监控:** 通过 `etcd` 监控所有 `DataServer` 的心跳和状态，并根据其负载制定副本放置策略。
  - **后台任务:** 负责副本的健康检查、修复和均衡。

### 2. DataServer (数据存储服务器)

- **核心职责:** 一个高性能的、基于 `BlockID` 的键值存储引擎。
- **技术栈:** Go, `BadgerDB`, `mmap`, `etcd`, gRPC.
- **关键功能:**
  - **块存储:** 将数据块以追加写的方式存入大型物理文件中，并通过 `mmap` 提升 I/O 效率。
  - **持久化索引:** 使用 `BadgerDB` 存储 `BlockID` 到其物理位置（文件、偏移量、长度、Checksum）的映射。
  - **Pipelined Replication:** 在写入时，作为主副本负责将数据并行转发给从副本，并等待确认，保证数据一致性。
  - **逻辑删除与GC:** 删除操作仅为逻辑标记，通过后台周期性的垃圾回收（GC）机制来压缩数据、回收物理空间。
  - **服务注册:** 启动后向 `etcd` 注册自身，并通过租约维持心跳。

### 3. Client (客户端)

- **核心职责:** 用户与 `minFS` 系统交互的统一入口，以交互式命令行工具 (CLI) 呈现。
- **技术栈:** Go, `spf13/cobra`, `c-bata/go-prompt`, gRPC.
- **关键功能:**
  - **交互式Shell:** 提供类似 `bash` 的交互环境，支持命令历史和自动补全。
  - **服务发现:** 透明地处理 `MetaServer` 的 Leader 切换和重定向。
  - **数据流管理:** 负责将大文件切块，并根据 `MetaServer` 的计划执行写入和读取流程。
  - **端到端校验:** 在读取数据后，必须通过 Checksum 校验数据完整性，防止数据损坏。
  - **容错处理:** 在读写失败时，能自动从其他副本进行重试。

---

## 核心工作流程

### 文件创建与写入流程 (Pipelined Replication)

客户端只将数据推送到一个主副本，由主副本负责将数据并行复制到其他从副本，减轻客户端上行带宽压力并提升容错能力。

```mermaid
sequenceDiagram
    participant Client as 客户端
    participant MetaServer as 元数据服务器
    participant DataServer1 as 主副本 (DS1)
    participant DataServer2 as 从副本 (DS2)
    participant DataServer3 as 从副本 (DS3)

    Client->>+MetaServer: 1. 请求写入计划 (路径, 文件大小)
    MetaServer-->>-Client: 2. 返回完整写入方案<br>[{Block_1, [DS1(主), DS2, DS3]}, ...]

    loop 针对写入方案中的每一个块
        Client->>+DataServer1: 3. 写入 Block_N (数据)
        
        par 并行转发
            DataServer1->>+DataServer2: 4. 转发 Block_N
            DataServer2-->>-DataServer1: 5. ack
        and
            DataServer1->>+DataServer3: 4. 转发 Block_N
            DataServer3-->>-DataServer1: 5. ack
        end
        
        DataServer1-->>-Client: 6. 写入成功 (ack)
    end

    Client->>+MetaServer: 7. 提交写入 (CommitWrite)
    MetaServer-->>-Client: 8. 提交成功，文件写入完成
```

### 文件读取流程 (并行读取)

客户端从 `MetaServer` 获取所有块的副本位置后，并行地向不同的 `DataServer` 读取不同的块，以最大化读取吞吐量。

```mermaid
sequenceDiagram
    participant Client as 客户端
    participant MetaServer as 元数据服务器
    participant DataServer_A as 数据服务器 (副本A)
    participant DataServer_B as 数据服务器 (副本B)

    Client->>+MetaServer: 1. 打开文件请求 (文件名)
    MetaServer-->>-Client: 2. 返回文件元数据<br>[ {BlockID_1, [DS_A, ...], Chksum}, {BlockID_2, [DS_B, ...], Chksum} ]

    par "并行读取"
        Client->>+DataServer_A: 3a. 读取文件块 (BlockID_1)
        DataServer_A-->>-Client: 4a. 返回文件块数据 (BlockID_1)
    and
        Client->>+DataServer_B: 3b. 读取文件块 (BlockID_2)
        DataServer_B-->>-Client: 4b. 返回文件块数据 (BlockID_2)
    end

    Note over Client: 5. 并行校验所有数据块的Checksum<br>6. 若校验失败则从其他副本重试<br>7. 在内存中按序重组文件
```

### 文件删除流程 (逻辑删除与GC)

删除操作仅在元数据层面进行逻辑标记，真正的空间回收由 `DataServer` 的后台GC服务周期性地触发，避免对在线性能造成冲击。

```mermaid
sequenceDiagram
    participant Client as 客户端
    participant MetaServer as 元数据服务器
    participant DataServer as 数据服务器
    participant GC_Service as 周期性GC服务

    Client->>+MetaServer: 1. 请求删除文件
    Note over MetaServer: 将文件标记为“已删除”
    MetaServer-->>-Client: 2. 删除成功 (快速同步响应)

    MetaServer->>+DataServer: 3. 异步请求删除文件块 (BlockID)
    Note over DataServer: 将对应的文件块标记为“已删除”

    loop 周期性检查 (例如：每晚低峰期)
        GC_Service->>+DataServer: 4. 触发周期性GC检查
        alt 空间浪费 > 阈值
            DataServer->>DataServer: 5. 执行GC：重写有效数据，回收空间
        else
            DataServer->>DataServer: 5. 跳过GC
        end
    end
```

---

## 如何构建与运行

(此部分待补充具体的编译命令和启动脚本)
