---
title: "Netty 第一课 · Java NIO 基础"
date: 2026-12-26 16:00:01
categories:
  - Java
tags:
  - Netty
disableNunjucks: true
---

Netty 学习笔记 · **第 1 课** · [第 2 课](/posts/netty-02/) · [第 3 课](/posts/netty-03/)

根据第一课的课堂笔记整理，以 Java 8 为例。课堂截图放在对应的讲解旁，代码和自测题可直接在这份笔记里查阅。

学完这章，应该能回答三个问题。**Channel 指向哪里，ByteBuffer 里的数据怎么读，Selector 怎么让一个线程照看多条连接？**

下一课在 TCP 服务端里用到这些概念。见 [Netty 第二课 · Java NIO 网络编程](/posts/netty-02/)。

## 1. Channel、ByteBuffer、Selector 各管什么

| 组件 | 管什么 | 例子 |
| --- | --- | --- |
| Channel | 对哪个 I/O 对象执行读写 | FileChannel 对应打开的文件，SocketChannel 对应网络连接 |
| ByteBuffer | 字节读到哪里、写出哪些字节、当前处理到哪里 | 调用 channel.read(buffer) 后，从 buffer 取数据 |
| Selector | 哪些已注册的通道可以尝试某种操作 | 有连接可接收、某条连接可读、某条连接可写 |

~~~text
用户态 Java 进程                  内核态
FileChannel ── 通过文件描述符 ──► 已打开的文件
ByteBuffer  ◀── read() 拷贝 ────── 文件页缓存 ◀── 按需加载 ── 磁盘
~~~

从 **Channel 的角度**，read 是读文件。从 **Buffer 的角度**，这一步是把字节写入缓冲区，所以 buffer 的 position 向前推进。普通 FileChannel 不属于可注册到 Selector 的通道。下面的连接模型讨论的是 SocketChannel 等网络通道。 [FileChannel API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/FileChannel.html) · [Selector API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/Selector.html)

![Channel、ByteBuffer 和内核页缓存的关系](/media/netty/netty-01/01-channel-buffer-page-cache.png)

*图 1 · 便签里的文件读取示意图。Channel 用来发起读取，数据落在 ByteBuffer 对应的内存里。*

### 从一连接一线程到 Selector

| 模型 | 线程在等什么 | 连接数增大时会发生什么 |
| --- | --- | --- |
| 一连接一线程 | 每个线程等自己那条连接的读写 | 大量空闲连接也会占住线程。线程栈占用内存，可运行线程过多时还会增加调度开销 |
| 阻塞 I/O + 固定线程池 | 每个工作线程等当前任务所处理的连接 | 如果任务从接入一直处理到连接关闭，池可能被空闲长连接占满。短任务更容易释放线程 |
| 非阻塞 I/O + Selector | 一个线程在 select() 等多条连接的就绪事件 | 当许多连接大部分时间空闲时，少量线程也可以管理很多连接。事件处理仍要做实际读写和业务工作 |

![一条 Socket 连接由一个线程负责](/media/netty/netty-01/02-one-thread-per-connection.png)

*图 2 · 一连接一线程。即使某条连接暂时没有数据，它对应的线程也要等它。*

![阻塞 I/O 中多条连接使用固定大小线程池](/media/netty/netty-01/03-blocking-thread-pool.png)

*图 3 · 固定线程池。线程数有上限，连接任务什么时候释放线程，取决于任务怎样划分。*

![单个线程通过 Selector 管理多个 Channel](/media/netty/netty-01/04-selector-multiplexing.png)

*图 4 · Selector。一个线程等多个通道的就绪事件，哪条连接就绪就处理哪条。*

~~~text
连接 A ─┐
连接 B ─┼──► Selector ──► I/O 线程 ──► 处理这轮就绪的连接
连接 C ─┘
~~~

典型顺序是把网络通道设置为非阻塞，注册感兴趣的事件，然后循环调用 select()、遍历 selectedKeys()、处理并移除已处理的 key。**select() 可以阻塞，阻塞的是「等任意一条连接就绪」这一步**。非阻塞的是对单条通道的读写调用。就绪只意味着可以尝试操作，应用层的一条消息可能仍要积累多次读取。高流量或耗时业务需要限制单轮工作量，避免其他连接等太久。 [Selector API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/Selector.html)

## 2. 用 position 和 limit 看懂 ByteBuffer

- **capacity** 是容量，创建后固定。
- **position** 是下一次相对读写的位置。
- **limit** 是本轮读写的上界，那个下标本身不可访问。
- **remaining()** 等于 limit − position。

![ByteBuffer 初始状态的 position、limit 和 capacity](/media/netty/netty-01/05-buffer-initial-position.png)

*图 5 · 初始状态。position 从 0 开始，limit 等于 capacity，整个缓冲区都可以写。*

设容量为 8，先写入 ASCII 字节 a、b、c、d，再只读 a、b：

| 操作后 | position | limit | capacity | 接下来会怎样 |
| --- | ---: | ---: | ---: | --- |
| allocate(8) | 0 | 8 | 8 | 可以从下标 0 写 |
| put 四个字节 | 4 | 8 | 8 | 下一次写在下标 4 |
| flip() | 0 | 4 | 8 | 从 a 开始读，读到下标 4 前停止 |
| get() 两次 | 2 | 4 | 8 | c、d 尚未读 |
| compact() | 2 | 8 | 8 | c、d 移到下标 0、1，从下标 2 继续写 |

**flip()** 把旧 position 设为新 limit，再把 position 归零。**clear()** 把 position 设为 0、limit 设为 capacity，旧字节可能还在内存里，但下一轮可以覆盖它们。**compact()** 则把尚未消费的区间 [position, limit) 移到前面，再接着写。 [ByteBuffer API](https://docs.oracle.com/javase/8/docs/api/java/nio/ByteBuffer.html)

![写入四个字节以及 flip 前后的指针变化](/media/netty/netty-01/06-buffer-write-and-flip.png)

*图 6 · 写入四个字节再 flip()。旧 position 划出有效数据的末尾，读取从下标 0 开始。*

![读取完毕及 clear 后的指针变化](/media/netty/netty-01/07-buffer-read-and-clear.png)

*图 7 · 读完再 clear()。position 回到 0，整个容量重新开放给写入。*

> 我的理解
>
> 🔴 **有数据没有读完，先把没有读完的数据压缩到前面**

![compact 将未读字节移到缓冲区开头](/media/netty/netty-01/08-buffer-compact.png)

*图 8 · 中途需要继续接收数据就用 compact()。没读完的字节留在最前面，新字节接在后面。*

| API | 容易记混的地方 |
| --- | --- |
| get() 和 put(b) | 从当前 position 开始操作，成功后向前推进 |
| get(i) | 查看指定下标，position 保持原位，适合找分隔符 |
| rewind() | position 归零，保留 limit，可以重读当前这段数据 |
| mark() 和 reset() | 记住 position，再回到该位置。flip()、clear()、compact()、rewind() 会清除标记 |

### 实验一 · 用 10 字节的缓冲区读文件

![ByteBuffer 的写入、flip、读取、clear 或 compact 循环](/media/netty/netty-01/09-buffer-read-loop.png)

*图 9 · 实验中的操作顺序。先写入，再 flip()，消费完用 clear()，还有半条消息就用 compact()。*

![读文件练习的原始输入截图](/media/netty/netty-01/10-read-demo-input.png)

*图 10 · 便签中的输入文件截图。下面的命令会生成一份用于复现实验的 14 字节 ASCII 文件。*

把下面存为 ReadFileDemo.java。用不带换行的 14 字节 ASCII 内容就能复现便签里的分批读取。

~~~java
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;

public class ReadFileDemo {
    public static void main(String[] args) throws IOException {
        try (FileChannel channel = FileChannel.open(Paths.get(args[0]))) {
            ByteBuffer buffer = ByteBuffer.allocate(10);
            int read;
            while ((read = channel.read(buffer)) != -1) {
                buffer.flip();
                System.out.println(read + " bytes: " + StandardCharsets.US_ASCII.decode(buffer));
                buffer.clear();
            }
        }
    }
}
~~~

~~~sh
printf '%s' '1234567890abcd' > data.txt
javac ReadFileDemo.java
java ReadFileDemo data.txt
~~~

这次实验读到两批，分别是 **10 bytes: 1234567890** 和 **4 bytes: abcd**。下一次 read() 返回 −1，表示到达文件末尾。示例用 ASCII。读 UTF-8 文本时，一个汉字的字节可能跨两批，应该用能跨批保留状态的解码器，或先收齐一条完整消息再解码。 [FileChannel API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/FileChannel.html)

![读文件练习中先读取十个字节再读取四个字节的日志](/media/netty/netty-01/11-read-demo-output.png)

*图 11 · 原始实验日志。先读到 10 字节，再读到 4 字节，最后返回 −1。*

#### 课堂原代码 · 读文件

原例逐字节调用 get()，通过 log.debug() 打印读取结果。输入路径和日志配置来自课程工程。

~~~java
public static void main(String[] args) {
        // FileChannel
        // 1. 输入输出流， 2. RandomAccessFile
        try (FileChannel channel = new FileInputStream("src/test/java/cn/itcast/nio/c2/data.txt").getChannel()) {
            // 准备缓冲区
            ByteBuffer buffer = ByteBuffer.allocate(10);
            while(true) {
                // 从 channel 读取数据，向 buffer 写入
                int len = channel.read(buffer);
                log.debug("读取到的字节数 {}", len);
                if(len == -1) { // 没有内容了
                    break;
                }
                // 打印 buffer 的内容
                buffer.flip(); // 切换至读模式
                while(buffer.hasRemaining()) { // 是否还有剩余未读数据
                    byte b = buffer.get();
                    log.debug("实际字节 {}", (char) b);
                }
                buffer.clear(); // 切换为写模式
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
~~~

### 字符串与 ByteBuffer 的转换

~~~java
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

class BufferTextDemo {
    public static void main(String[] args) {
        String text = "你好，Netty";

        ByteBuffer written = ByteBuffer.allocate(32);
        written.put(text.getBytes(StandardCharsets.UTF_8));
        written.flip();

        ByteBuffer encoded = StandardCharsets.UTF_8.encode(text);
        ByteBuffer wrapped = ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));

        for (ByteBuffer buffer : new ByteBuffer[] { written, encoded, wrapped }) {
            System.out.println(StandardCharsets.UTF_8.decode(buffer));
        }
    }
}
~~~

put() 把 position 推到了数据末尾，所以要先 flip()。encode() 的结果已准备好读，wrap(array) 则从 position=0 开始访问现有数组，两者都可以直接解码。decode() 会消费当前可读字节。 [ByteBuffer API](https://docs.oracle.com/javase/8/docs/api/java/nio/ByteBuffer.html) · [Charset API](https://docs.oracle.com/javase/8/docs/api/java/nio/charset/Charset.html)

#### 课堂原代码 · 字符串与 ByteBuffer 转换

原例对比 put()、UTF_8.encode() 和 wrap()，用课程的 debugAll() 观察缓冲区。

~~~java
public static void main(String[] args) {
        // 1. 字符串转为 ByteBuffer
        ByteBuffer buffer1 = ByteBuffer.allocate(16);
        buffer1.put("hello".getBytes());
        debugAll(buffer1);

        // 2. Charset
        ByteBuffer buffer2 = StandardCharsets.UTF_8.encode("hello");
        debugAll(buffer2);

        // 3. wrap
        ByteBuffer buffer3 = ByteBuffer.wrap("hello".getBytes());
        debugAll(buffer3);

        // 4. 转为字符串
        String str1 = StandardCharsets.UTF_8.decode(buffer2).toString();
        System.out.println(str1);

        buffer1.flip();// 第一种方法直接写进去的，索引位置在最前面，所以需要先切换回读模式
        String str2 = StandardCharsets.UTF_8.decode(buffer1).toString();
        System.out.println(str2);

    }
~~~

## 3. 堆缓冲区、直接缓冲区与页缓存

| 名称 | 字节放在哪里 | 对 I/O 有什么影响 |
| --- | --- | --- |
| HeapByteBuffer | 用户态的 Java 堆 | 常见 OpenJDK 实现做文件原生 I/O 时会借用临时直接缓冲区 |
| DirectByteBuffer | 用户态的 JVM 堆外 | 原生 I/O 可以使用这块内存的地址，省掉一次用户态内部搬运 |
| 内核页缓存 | 操作系统管理的物理页 | 缓存普通文件内容，供读取、写入或映射等操作使用 |

~~~text
read(heap)    内核页缓存 ──拷贝──► 临时直接缓冲区 ──拷贝──► Java 堆
read(direct)  内核页缓存 ──拷贝──► 直接缓冲区
mmap          用户态映射地址 ──访问──► 页缓存对应的同一批物理页
~~~

普通文件 read() 给内核一块可写的用户态地址。直接缓冲区的地址在读取期间保持稳定。Java 堆中的数组则可能被 GC 移动，常见实现用临时缓冲区来避免在阻塞 I/O 期间固定数组。直接缓冲区通常分配成本更高，单独调用 get() 或 put() 也未必更快。由 allocateDirect() 创建的直接缓冲区，其 Java 对象仍在堆里，对象可达性通常会影响底层内存何时能被清理。 [ByteBuffer API](https://docs.oracle.com/javase/8/docs/api/java/nio/ByteBuffer.html) · [OpenJDK 8 的 IOUtil](https://github.com/openjdk/jdk8u/blob/master/jdk/src/share/classes/sun/nio/ch/IOUtil.java)

### 读文件和发文件是两个问题

如果 Java 需要看内容，比如解析日志，mmap 给进程一个可读的虚拟地址，访问的是文件页缓存对应的物理页。它去掉了读取时的独立用户态副本。页还没加载时，第一次访问仍可能触发缺页，由操作系统按需从磁盘读取。

![原便签中对 mmap 访问页缓存的问答](/media/netty/netty-01/12-mmap-shared-file-pages.png)

*图 12 · 便签里保存的 mmap 问答。同一份文件数据可以通过用户态虚拟地址访问，因此省掉了读入独立缓冲区的拷贝。*

如果目的是**把文件发到网络**，可以一起比较从页缓存开始的三条路径。下表只数文件内容的主要 CPU 拷贝。磁盘加载和网卡 DMA 不计在里面。

| 路径 | 文件内容怎么走 | 典型 CPU 拷贝次数 |
| --- | --- | ---: |
| read(direct) + 普通 write | 页缓存 → 用户缓冲区 → 内核发送缓冲区 | 2 |
| mmap + 普通 write | 用户态通过映射访问页缓存，write 再把内容交给内核发送缓冲区 | 1 |
| sendfile 优化路径 | 内核把文件页交给网络发送路径，硬件支持时可直接从这些页取数据 | 0，取决于内核和网络路径 |

**映射是把同一批页映射进用户态地址空间，拷贝是把字节再写进另一块内存。** 两者的区别，就是这一课理解零拷贝的关键。 [FileChannel API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/FileChannel.html)

## 4. TCP 粘包和半包 · 用 compact() 保留尾巴

TCP 给应用提供的是连续字节流。发送端两次写入的内容可以在一次 read() 里收到，一次写入也可能被分多次收齐。分隔符、固定长度或长度字段，是应用层给字节流加的消息边界。课程例子约定每条消息用换行分隔。 [TCP 规范 RFC 9293](https://www.rfc-editor.org/rfc/rfc9293.html#section-3.7)

~~~text
第一次读到  Hello,world\nI'm zhangsan\nHo
拆出        Hello,world 和 I'm zhangsan
暂存        Ho
第二次读到  w are you?\n
拆出        How are you?
~~~

### 实验二 · 用换行拆消息

~~~java
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

class LineFramesDemo {
    public static void main(String[] args) {
        ByteBuffer buffer = ByteBuffer.allocate(32);

        buffer.put("Hello,world\nI'm zhangsan\nHo".getBytes(StandardCharsets.UTF_8));
        split(buffer);

        buffer.put("w are you?\n".getBytes(StandardCharsets.UTF_8));
        split(buffer);
    }

    private static void split(ByteBuffer buffer) {
        buffer.flip();
        for (int i = buffer.position(); i < buffer.limit(); i++) {
            if (buffer.get(i) == '\n') {
                byte[] frame = new byte[i - buffer.position()];
                buffer.get(frame);
                buffer.get(); // 消费换行符
                System.out.println(new String(frame, StandardCharsets.UTF_8));
            }
        }
        buffer.compact();
    }
}
~~~

get(i) 负责向前扫描，找到分隔符才用相对 get() 推进 position。第一次结束后，compact() 把 Ho 留在下标 0、1，position 变成 2。第二次数据从下标 2 接上，所以能恢复第三条消息。固定容量是这段练习的简化条件。实际接收时，需要约定最大消息长度，以及缓冲区已满却还没有分隔符时该怎么处理。

#### 课堂原代码 · 用换行拆消息

原例保留 main() 和 split()。先找到换行，再把整条消息复制到 target；compact() 留下未收齐的尾巴。

~~~java
public static void main(String[] args) {
         /*
         网络上有多条数据发送给服务端，数据之间使用 \n 进行分隔
         但由于某种原因这些数据在接收时，被进行了重新组合，例如原始数据有3条为
             Hello,world\n
             I'm zhangsan\n
             How are you?\n
         变成了下面的两个 byteBuffer (黏包，半包)
             Hello,world\nI'm zhangsan\nHo
             w are you?\n
         现在要求你编写程序，将错乱的数据恢复成原始的按 \n 分隔的数据
         */
        ByteBuffer source = ByteBuffer.allocate(32);
        // 一开始先接收到了这些数据
        source.put("Hello,world\nI'm zhangsan\nHo".getBytes());
        // 做处理接收，半包问题就是接收方的接受缓存区有限导致只能先处理这些护具
        split(source);
        // 又收到了新的数据
        source.put("w are you?\n".getBytes());
        split(source);
    }

    private static void split(ByteBuffer source) {
        source.flip();
        for (int i = 0; i < source.limit(); i++) {
            // 找到一条完整消息
            if (source.get(i) == '\n') {
                int length = i + 1 - source.position();
                // 把这条完整消息存入新的 ByteBuffer
                ByteBuffer target = ByteBuffer.allocate(length);
                // 从 source 读，向 target 写
                for (int j = 0; j < length; j++) {
                    target.put(source.get());
                }
                debugAll(target);
            }
        }
        source.compact();
    }
~~~

## 5. FileChannel、transferTo 和路径工具

FileChannel 可以通过 FileChannel.open() 打开，也可以从文件流或 RandomAccessFile 的 getChannel() 获得。**文件的 position 和缓冲区的 position 是两把独立的游标**。比如从文件第 100 字节开始，往一个空缓冲区读 10 字节，两边的位置会分别走到 110 和 10。 [FileChannel API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/FileChannel.html)

### 实验三 · 文件传文件

~~~java
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;

class TransferFileDemo {
    public static void main(String[] args) throws IOException {
        try (FileChannel from = FileChannel.open(Paths.get(args[0]), StandardOpenOption.READ);
             FileChannel to = FileChannel.open(Paths.get(args[1]),
                     StandardOpenOption.WRITE, StandardOpenOption.CREATE_NEW)) {
            long size = from.size();
            long offset = 0;
            while (offset < size) {
                long written = from.transferTo(offset, size - offset, to);
                if (written == 0) {
                    throw new IOException("传输未取得进展，源文件偏移量 " + offset);
                }
                offset += written;
            }
        }
    }
}
~~~

运行 java TransferFileDemo data.txt to.txt 时，目标路径要尚不存在。示例假定源文件在复制期间保持不变。transferTo() 的返回值是**这次实际传出的字节数**，因此用 offset 循环推进。原便签直接做 left -= 返回值，如果返回 0，循环会原地打转。OpenJDK 8 的内部请求上限接近 2 GiB，但调用者始终应以返回值计算进度。 [FileChannel API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/FileChannel.html) · [OpenJDK 8 的 transferTo 实现](https://github.com/openjdk/jdk8u/blob/master/jdk/src/share/classes/sun/nio/ch/FileChannelImpl.java#L541-L572)

在课程的 **macOS + OpenJDK 8** 场景，源和目标都是普通文件。macOS 的 sendfile 需要 socket 作为目标，JDK 会退回到分段映射源文件，再写入目标文件。调用者不用分配 ByteBuffer，JDK 内部仍会创建 MappedByteBuffer，写目标文件时仍有数据拷贝。 [OpenJDK 8 的 macOS 原生分支](https://github.com/openjdk/jdk8u/blob/master/jdk/src/solaris/native/sun/nio/ch/FileChannelImpl.c#L178-L197) · [内存映射回退路径](https://github.com/openjdk/jdk8u/blob/master/jdk/src/share/classes/sun/nio/ch/FileChannelImpl.java#L460-L488)

#### 课堂原代码 · transferTo 文件传输

原例通过 left 记录剩余量。前面的独立示例补了返回 0 时的处理。

~~~java
public static void main(String[] args) {
        try (
                FileChannel from = new FileInputStream("data.txt").getChannel();
                FileChannel to = new FileOutputStream("to.txt").getChannel();
        ) {
            // 效率高，底层会利用操作系统的零拷贝进行优化, transferTo一次最大 2g 数据
            long size = from.size();
            // left 变量代表还剩余多少字节
            for (long left = size; left > 0; ) {
                System.out.println("position:" + (size - left) + " left:" + left);
                // transferTo 返回一次实际传输到字节数
                left -= from.transferTo((size - left), left, to);
            }
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
~~~

### Java 8 的路径工具速查

| 要做什么 | 常用 API |
| --- | --- |
| 表示路径 | Paths.get("data", "demo.txt") |
| 把子路径接在目录下 | dir.resolve("demo.txt") |
| 清理路径里的 . 和 .. | path.normalize() |
| 查看文件是否存在或有多大 | Files.exists(path)、Files.size(path) |
| 创建目录、复制或删除文件 | Files.createDirectories(dir)、Files.copy(from, to)、Files.deleteIfExists(path) |

Java 8 中，Path 表示路径，Paths 负责创建 Path，Files 提供实际的文件系统操作。普通文件复制可以直接调用 Files.copy()。这里用 transferTo() 是为了练习 Channel、偏移量和短传输。 [Path API](https://docs.oracle.com/javase/8/docs/api/java/nio/file/Path.html) · [Files API](https://docs.oracle.com/javase/8/docs/api/java/nio/file/Files.html)

## 6. 自测

1. 容量为 8 的缓冲区写入 4 字节，flip() 后读掉 2 字节，再 compact()。此时 position 和 limit 各是多少？
2. 一条连接一次 read() 返回 30 个字节，可以断定读完一条消息吗？
3. 普通文件 read(direct) 和 mmap 相比，各省掉哪次拷贝？
4. transferTo() 本次返回 0，原笔记的循环会发生什么？

**参考答案**

1. position=2，limit=8。剩下的两字节移到了下标 0、1。
2. 不能。30 字节可能包含多条、恰好一条，或只包含一条的一部分，得按协议找边界。
3. read(direct) 省掉临时直接缓冲区到 Java 堆的拷贝。mmap 通过映射访问同一批页，省掉页缓存到独立用户态缓冲区的拷贝。
4. left 保持原值，循环没有进展。示例显式报错。能暂时不可写的非阻塞目标则应在适当的可写事件后继续。
