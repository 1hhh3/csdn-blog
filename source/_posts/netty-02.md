---
title: "Netty 第二课 · Java NIO 网络编程"
date: 2026-12-26 16:00:02
categories:
  - Java
tags:
  - Netty
disableNunjucks: true
---

Netty 学习笔记 · [第 1 课](/posts/netty-01/) · **第 2 课** · [第 3 课](/posts/netty-03/)

以课程使用的 Java 8 为例。第一课的 [NIO 基础](Netty%20第一课%20-%20NIO%20基础.md) 讲了 ByteBuffer 的读写切换。这一课把它放进 TCP 服务端，依次处理连接接入、读半条消息、写不完一条消息，以及把连接交给其他线程。

## 1. Selector 的四种事件

| 事件 | 注册在哪种 Channel 上 | 就绪以后做什么 |
| --- | --- | --- |
| OP_ACCEPT | 服务端的 ServerSocketChannel | 调用 accept() 取出新连接。返回的 SocketChannel 对应这一条连接 |
| OP_CONNECT | 主动发起非阻塞连接的 SocketChannel | 调用 finishConnect() 完成连接建立，或处理连接失败 |
| OP_READ | 已连接的 SocketChannel | 尝试 read()。返回正数表示收到字节，0 表示这次没读到数据，−1 表示对端的发送方向已到达流末尾 |
| OP_WRITE | 已连接的 SocketChannel | 尝试把待发字节交给操作系统。仍可能出现短写或返回 0 |

新建的 SocketChannel 默认是阻塞模式。便签里的客户端直接调用 connect()，因此能用它来观察服务端的 ACCEPT 和 READ，但不会演示客户端自己的 OP_CONNECT。非阻塞客户端如果 connect() 返回 false，才需要注册 OP_CONNECT，并在就绪后调用 finishConnect()。同一个 Key 可以同时就绪多个操作。 [SelectionKey API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/SelectionKey.html) · [SocketChannel API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/SocketChannel.html)

### selectedKeys() 和注册表是两回事

> 我的理解
>
> 🔴 **一个key管理一个channel,然后根据selector返回不同类型的key可以获取到对应的channel来进行操作，连接事件就拿到服务端channel获取新的客户端连接，可读事件就拿到对应的客户端channel读取数据，这里记住拿到key之后要删除，因为selector只会忘selectorKeys里面加数据，不会删除，如果没有删除，那么下次便利还会拿到这个key，但这个key实际上没有接受到新的事件，导致报错**

一个 SelectionKey 对应一个 **Channel 在某个 Selector 上的一次注册**。key.channel() 给你通道，interestOps() 是你关注的事件位，readyOps() 是本轮检测到就绪的事件位。

- select() 返回一个计数，程序从 selectedKeys() 取就绪的 Key。
- iter.remove() 从 **这批就绪集合**移走当前 Key。它依旧在注册表里，下次就绪时还会收到通知。漏掉这步，旧 Key 会留在集合里，下一轮可能被重复处理。例如重复调用非阻塞 accept() 时，已无待接收连接就会返回 null。
- key.cancel() 取消注册，Selector 会在后续选择过程中清理。连接出错或无需继续使用时，还要关闭 Channel。普通 EOF 只说明对端不再发送，是否继续写取决于协议。

![接入事件与 Selector 中的两组 Key](/media/netty/netty-02/01-accept-key.png)

*图 1 · 服务端监听通道的 Key 到了就绪集合，accept() 会从这个通道取新连接。*

![接入和读取事件对应不同的 SelectionKey](/media/netty/netty-02/02-selected-keys.png)

*图 2 · 截图里的 iter.remove() 对应的是本轮就绪集合；已注册的客户端通道仍由 Selector 管理。*

小心把「忘了移除旧 Key」理解成「select() 一定不阻塞」。selectedKeys() 可以留有旧 Key，select() 仍按就绪条件及 wakeup()、中断、关闭等规则返回。 [Selector API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/Selector.html) · [SelectionKey API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/SelectionKey.html)

### accept 到 read 的顺序

~~~text
客户端                      I/O 线程 / Selector                      服务端通道
  │ connect() ──────────────────► OP_ACCEPT 就绪 ───────► ServerSocketChannel.accept()
  │                                      │                          │
  │                                      ◄────── 新 SocketChannel ──┘
  │                                      │ configureBlocking(false)，注册 OP_READ
  │ 发出 TCP 字节 ──────────────► OP_READ 就绪
  │                                      │ 通过 key.channel() 找到该连接
  │                                      └──► SocketChannel.read(该连接的接收缓冲区)
~~~

监听通道负责接入。每条连接都有独立的 SocketChannel，读写消息用的是连接通道。处理前先移走当前就绪 Key，取到 null 就结束这次 accept 分支。

### 课堂原代码 · 服务端和客户端

先启动 Server，再运行 Client，就能看到服务端的 ACCEPT 事件。客户端随后发送字节，服务端才会读到数据。原例每次读取只分配 4 字节，用来观察分批读取；下面的小节会说明怎样把跨多次读取的消息拼起来。

#### 服务端 Server

~~~java
public class Server {

    public static void main(String[] args) throws IOException {
        // 1. 创建 selector, 管理多个 channel
        Selector selector = Selector.open();
        ServerSocketChannel ssc = ServerSocketChannel.open();
        // 非阻塞
        ssc.configureBlocking(false);
        // 2. 建立 selector 和 channel 的联系（注册）
        // SelectionKey 就是将来事件发生后，通过它可以知道事件和哪个channel的事件，SelectionKey对应serverSocketChannel
        SelectionKey sscKey = ssc.register(selector, 0, null);
        // key 只关注 accept 事件
        sscKey.interestOps(SelectionKey.OP_ACCEPT);
        log.debug("sscKey:{}", sscKey);
        ssc.bind(new InetSocketAddress(8080));
        while (true) {
            // 3. select 方法, 没有事件发生，线程阻塞，有事件，线程才会恢复运行
            // select 在事件未处理时，它不会阻塞, 事件发生后要么处理，要么取消，不能置之不理
            selector.select();
            // 4. 处理事件, selectedKeys 内部包含了所有发生的事件
            Iterator<SelectionKey> iter = selector.selectedKeys().iterator(); // accept, read
            while (iter.hasNext()) {
                SelectionKey key = iter.next();
                // 处理key 时，要从 selectedKeys 集合中删除，否则下次处理就会有问题
                iter.remove();
                log.debug("key: {}", key);
                // 5. 区分事件类型
                if (key.isAcceptable()) { // 如果是 accept,新的客户端发起连接，就拿出服务端channel来获取客户端的连接
                    ServerSocketChannel channel = (ServerSocketChannel) key.channel();
                    // 拿到客户端的channel
                    SocketChannel sc = channel.accept();
                    sc.configureBlocking(false);
                    // 把当前客户端的channel也加入selector进行监听
                    SelectionKey scKey = sc.register(selector, 0, null);
                    // 这个key关注可读事件
                    scKey.interestOps(SelectionKey.OP_READ);
                    log.debug("{}", sc);
                    log.debug("scKey:{}", scKey);
                } else if (key.isReadable()) { // 如果是 read
                    try {
                        // 拿到客户端端channel
                        SocketChannel channel = (SocketChannel) key.channel(); // 拿到触发事件的channel
                        ByteBuffer buffer = ByteBuffer.allocate(4);
                        // 写入数据到buffer
                        int read = channel.read(buffer); // 如果是正常断开，read 的方法的返回值是 -1
                        if(read == -1) {
                            key.cancel();
                        } else {
                            // 设置为可读
                            buffer.flip();
//                            debugAll(buffer);
                            System.out.println(Charset.defaultCharset().decode(buffer));
                        }
                    } catch (IOException e) {
                        e.printStackTrace();
                        key.cancel();  // 因为客户端断开了,因此需要将 key 取消（从 selector 的 keys 集合中真正删除 key）
                    }
                }
            }
        }
    }
}
~~~

#### 客户端 Client

~~~java
public class Client {
    public static void main(String[] args) throws IOException {
        SocketChannel sc = SocketChannel.open();
        sc.connect(new InetSocketAddress("localhost", 8080));
        SocketAddress address = sc.getLocalAddress();
        System.out.println("waiting...");
//        sc.close();
    }
}
~~~

## 2. 半包、粘包与每条连接自己的读缓冲区

TCP 交给应用的是字节流。一次 read() 可能不到一条消息，也可能有多条。**消息边界**由协议定义。

| 方式 | 怎么拆包 | Netty 解码器 |
| --- | --- | --- |
| 固定长度 | 约定恰好 N 字节一条，攒够 N 字节就拆一条 | FixedLengthFrameDecoder |
| 特殊分隔符 | 扫描分隔符，例如换行；正文可出现该符号时要约定转义 | LineBasedFrameDecoder / DelimiterBasedFrameDecoder |
| 长度字段 | 先攒够头部，校验正文长度，再等整帧收齐 | LengthFieldBasedFrameDecoder |

**接收端的处理顺序**：追加新字节 → 循环拆出所有完整消息 → compact() 保留未收齐的尾巴。长度字段记录**字节数**，例如 UTF-8 的「你好」占 6 字节。长度还要校验范围，并明确是否包含头部。头没收齐或正文没收齐时，保留当前帧的数据，等下一次可读；不用知道长度就立刻分配同样大小的缓冲区。 [TCP 规范](https://www.rfc-editor.org/rfc/rfc9293.html#section-3.7) · [Netty 长度字段解码器](https://netty.io/4.1/api/io/netty/handler/codec/LengthFieldBasedFrameDecoder.html)

![多个客户端和各自的缓冲区](/media/netty/netty-02/03-per-channel-buffer.png)

*图 3 · 不同连接的字节各自积累，哪怕它们由同一个 I/O 线程读取。*

假设连接 A 读到 HELLO\nWOR，连接 B 读到 OK\n。A 的 WOR 必须留在 **A 自己的连接状态**里，下一批 LD\n 才能拼成 WORLD。通常把接收 ByteBuffer 挂在对应的 SelectionKey 上。缓冲区如果每次可读就重新分配，上一批的半条消息会丢失。

![为每条连接保留缓冲区及两种扩容思路](/media/netty/netty-02/04-buffer-sizing.png)

*图 4 · 连续缓冲区扩容时要复制未读内容，分段缓冲则要处理跨段的读取。*

先给每条活跃连接较小的缓冲区。满了还有一条消息没收齐时，可以在限额内扩容并复制未读内容，也可以用分段缓冲减少搬运。举个量级例子，100 万条连接如果各预留 1 MiB，仅缓冲区就接近 1 TiB。实际实现还要设**单帧上限**，避免一直没收到分隔符就无限扩容。

## 3. OP_WRITE · 有待发数据时才关注

非阻塞 write() 返回的是**本次接收进内核发送缓冲区的字节数**，不能用它判断对方已经收到多少。通常先尝试写一次，写不完才关注 OP_WRITE。

~~~text
第一次尝试 write()
  ├─ 已写完                  → 保持原来的关注项
  └─ 还有数据或 write 返回 0 → 保存 buffer 和 position，打开 OP_WRITE
                                      │
                                      ▼
                                可写时再 write()
                                      │
                               全部写完后关闭 OP_WRITE
~~~

如果一直关注 OP_WRITE，而连接大部分时间都可写，Selector 可能反复唤醒，线程却没有数据可发送。打开和关闭事件位分别用 | OP_WRITE 和 & ~OP_WRITE。和便签里的加减法相比，位运算可以安全地重复打开或关闭同一位，并保留其他事件位。还要留意，一条连接可能同时积累读半包和写半包，实际常把**读缓冲区和待发送数据**放进同一个连接状态对象。 [SocketChannel API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/SocketChannel.html) · [SelectionKey API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/SelectionKey.html)

### 课堂原代码 · WriteServer

顺着第一次 write()、attach(buffer)、下一次 isWritable() 的顺序读。原例用加减法开关 OP_WRITE，上面讲解中的位运算是继续实现时可用的写法。

~~~java
public class WriteServer {
    public static void main(String[] args) throws IOException {
        ServerSocketChannel ssc = ServerSocketChannel.open();
        ssc.configureBlocking(false);
        Selector selector = Selector.open();
        ssc.register(selector, SelectionKey.OP_ACCEPT);
        ssc.bind(new InetSocketAddress(8080));
        while (true) {
            selector.select();
            Iterator<SelectionKey> iter = selector.selectedKeys().iterator();
            while (iter.hasNext()) {
                SelectionKey key = iter.next();
                iter.remove();
                if (key.isAcceptable()) {
                    SocketChannel sc = ssc.accept();
                    sc.configureBlocking(false);
                    SelectionKey sckey = sc.register(selector, 0, null);
                    sckey.interestOps(SelectionKey.OP_READ);
                    // 1. 向客户端发送大量数据
                    StringBuilder sb = new StringBuilder();
                    for (int i = 0; i < 5000000; i++) {
                        sb.append("a");
                    }
                    ByteBuffer buffer = Charset.defaultCharset().encode(sb.toString());

                    // 2. 返回值代表实际写入的字节数
                    int write = sc.write(buffer);
                    System.out.println(write);

                    // 3. 判断是否有剩余内容
                    if (buffer.hasRemaining()) {
                        // 4. 关注可写事件   1                     4
                        sckey.interestOps(sckey.interestOps() + SelectionKey.OP_WRITE);
//                        sckey.interestOps(sckey.interestOps() | SelectionKey.OP_WRITE);
                        // 5. 把未写完的数据挂到 sckey 上
                        sckey.attach(buffer);
                    }
                } else if (key.isWritable()) {
                    ByteBuffer buffer = (ByteBuffer) key.attachment();
                    SocketChannel sc = (SocketChannel) key.channel();
                    int write = sc.write(buffer);
                    System.out.println(write);
                    // 6. 清理操作
                    if (!buffer.hasRemaining()) {
                        key.attach(null); // 需要清除buffer
                        key.interestOps(key.interestOps() - SelectionKey.OP_WRITE);//不需关注可写事件
                    }
                }
            }
        }
    }
}
~~~

### 可运行练习 · 换行回显服务端

把下面保存为 LineEchoServer.java。示例绑定本机回环地址，端口从命令行传入。每次按连接保存未读字节和待发送字节。读到完整的一行就原样回显；写不完就先处理写事件，写完再恢复读事件。缓冲区固定为 4096 字节，一条消息的上限是 **4096 字节，包含换行**。这样可以观察短读、拆包和可写事件，示例也给等待发送的数据留了明确的上限。

~~~java
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.Iterator;

public class LineEchoServer {
    private static final class Connection {
        final ByteBuffer input = ByteBuffer.allocate(4096);
        ByteBuffer output;
    }

    public static void main(String[] args) throws IOException {
        int port = Integer.parseInt(args[0]);
        try (Selector selector = Selector.open();
             ServerSocketChannel server = ServerSocketChannel.open()) {
            server.configureBlocking(false);
            server.bind(new InetSocketAddress("127.0.0.1", port));
            server.register(selector, SelectionKey.OP_ACCEPT);
            System.out.println("Listening on " + server.getLocalAddress());

            while (true) {
                selector.select();
                Iterator<SelectionKey> keys = selector.selectedKeys().iterator();
                while (keys.hasNext()) {
                    SelectionKey key = keys.next();
                    keys.remove();
                    if (!key.isValid()) {
                        continue;
                    }
                    if (key.isAcceptable()) {
                        accept(server, selector);
                        continue;
                    }
                    try {
                        if (key.isWritable()) {
                            flush(key);
                        }
                        if (key.isValid() && key.isReadable()
                                && (key.interestOps() & SelectionKey.OP_READ) != 0) {
                            read(key);
                        }
                    } catch (IOException e) {
                        close(key);
                    }
                }
            }
        }
    }

    private static void accept(ServerSocketChannel server, Selector selector)
            throws IOException {
        SocketChannel client = server.accept();
        if (client != null) {
            try {
                client.configureBlocking(false);
                client.register(selector, SelectionKey.OP_READ, new Connection());
            } catch (IOException e) {
                client.close();
                throw e;
            }
        }
    }

    private static void read(SelectionKey key) throws IOException {
        SocketChannel client = (SocketChannel) key.channel();
        Connection connection = (Connection) key.attachment();
        ByteBuffer input = connection.input;
        int count = client.read(input);
        if (count < 0) {
            close(key);
            return;
        }
        if (count == 0) {
            return;
        }

        input.flip();
        int completeEnd = input.position();
        for (int i = input.position(); i < input.limit(); i++) {
            if (input.get(i) == '\n') {
                completeEnd = i + 1;
            }
        }
        if (completeEnd > input.position()) {
            byte[] completeLines = new byte[completeEnd - input.position()];
            input.get(completeLines);
            connection.output = ByteBuffer.wrap(completeLines);
        }
        input.compact();
        if (!input.hasRemaining()) {
            throw new IOException("一行超过缓冲区容量");
        }
        if (connection.output != null) {
            flush(key);
        }
    }

    private static void flush(SelectionKey key) throws IOException {
        SocketChannel client = (SocketChannel) key.channel();
        Connection connection = (Connection) key.attachment();
        client.write(connection.output);
        if (connection.output.hasRemaining()) {
            key.interestOps(SelectionKey.OP_WRITE);
        } else {
            connection.output = null;
            key.interestOps(SelectionKey.OP_READ);
        }
    }

    private static void close(SelectionKey key) throws IOException {
        key.cancel();
        key.channel().close();
    }
}
~~~

运行 javac LineEchoServer.java 和 java LineEchoServer 8080，然后在另一窗口连接 nc 127.0.0.1 8080。更容易观察半包的办法是让测试客户端分两次写。例如先发 HE，等待时服务端没有回显，再发 LLO\nWORLD\n，服务端会按顺序回显两行。代码将同一批里的完整行一起回显，仅用于演示字节边界。

## 4. 多连接处理 · Boss 接入，Worker 读写

> 我的理解
>
> 🔴 **之前所有的处理都在一个线程，但是如果某一个客户端的读取内容太大，就会一直处理这个客户端，导致其他客户端的内容一直读取不到**

更准确地说，**某个连接在一次事件处理中占用线程过久**，就会拖慢同一线程上的其他连接。数据量大是一个原因，处理器里执行慢查询、阻塞调用或不受限地循环读取也会造成这个问题。多 Worker 能分摊连接，单个 Worker 内仍要控制每轮的处理量。

~~~text
Boss 线程                 Worker 0                      Worker 1
   │ accept()                 │ select()                   │ select()
   │ 轮询选 Worker 0          │                            │
   ├─ 提交注册任务 ──────────► 线程安全队列                │
   ├─ wakeup() ──────────────► select() 返回               │
   │                          ├─ 取任务，注册 OP_READ      │
   │                          └─ 后续处理该连接的读写      │
   │ accept()                 │                            │
   └─ 下一个连接 ─────────────────────────────────────────► 同样过程
~~~

便签里的代码在 Boss 线程先 wakeup()，再跨线程 register()，但声明的队列没有真正用起来。更清晰的写法是 **Boss 先入队，再 wakeup()；Worker 在自己的线程排空注册任务**。这样即使 Worker 正阻塞在 select()，醒过来也已能看到任务。wakeup() 的目标是指定的 Worker Selector。调用时没有正在进行的选择操作，则让下一次阻塞选择提前返回，多次唤醒可以合并。Worker 数量可以从 CPU 核数附近试起，再按连接数、处理耗时和负载观察调整。 [Selector API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/Selector.html)

### 课堂原代码 · MultiThreadServer

先看 Boss 接收连接并轮询选择 Worker，再看 register() 和 Worker.run()。原代码保留了 Boss 直接注册的写法，上面的时序图展示了「入队 → 唤醒 → Worker 注册」的改进方式。

~~~java
@Slf4j
public class MultiThreadServer {
    public static void main(String[] args) throws IOException {
        Thread.currentThread().setName("boss");
        ServerSocketChannel ssc = ServerSocketChannel.open();
        ssc.configureBlocking(false);
        Selector boss = Selector.open();
        SelectionKey bossKey = ssc.register(boss, 0, null);
        bossKey.interestOps(SelectionKey.OP_ACCEPT);
        ssc.bind(new InetSocketAddress(8080));
        // 1. 创建固定数量的 worker 并初始化，线程数创建的数量和cpu核数保持一致，这样才能最大的发挥效率
        Worker[] workers = new Worker[Runtime.getRuntime().availableProcessors()];
        for (int i = 0; i < workers.length; i++) {
            workers[i] = new Worker("worker-" + i);
        }
        AtomicInteger index = new AtomicInteger();
        while(true) {
            boss.select();
            // 监听到有可连接事件
            Iterator<SelectionKey> iter = boss.selectedKeys().iterator();
            while (iter.hasNext()) {
                SelectionKey key = iter.next();
                // 处理完之后需要移除，不然下一次继续处理就会报错
                iter.remove();
                if (key.isAcceptable()) {
                    // 获取可连接事件的客户端channel连接
                    SocketChannel sc = ssc.accept();
                    // 设置为非阻塞
                    sc.configureBlocking(false);
                    log.debug("connected...{}", sc.getRemoteAddress());
                    // 2. 关联 selector
                    log.debug("before register...{}", sc.getRemoteAddress());
                    // round robin 轮询
                    workers[index.getAndIncrement() % workers.length].register(sc); // boss 调用 初始化 selector , 启动 worker-0
                    log.debug("after register...{}", sc.getRemoteAddress());
                }
            }
        }
    }
    static class Worker implements Runnable{
        private Thread thread;
        private Selector selector;
        private String name;
        private volatile boolean start = false; // 还未初始化
        private ConcurrentLinkedQueue<Runnable> queue = new ConcurrentLinkedQueue<>();
        public Worker(String name) {
            this.name = name;
        }

        // 初始化线程，和 selector
        public void register(SocketChannel sc) throws IOException {
            if(!start) {
                selector = Selector.open();
                // this就是当前Runnable对象
                thread = new Thread(this, name);
                thread.start();
                start = true;
            }
            selector.wakeup(); // 唤醒 select 方法 boss，不论什么时候执行，肯定会唤醒一次
            // 把新连接的客户端channel绑定到当前worker的selector中，让当前worker的selector来监听这些客户端的可读事件
            sc.register(selector, SelectionKey.OP_READ, null); // boss
        }

        @Override
        public void run() {
            while(true) {
                try {
                    selector.select(); // worker-0  阻塞
                    Iterator<SelectionKey> iter = selector.selectedKeys().iterator();
                    while (iter.hasNext()) {
                        SelectionKey key = iter.next();
                        iter.remove();
                        if (key.isReadable()) {
                            ByteBuffer buffer = ByteBuffer.allocate(16);
                            SocketChannel channel = (SocketChannel) key.channel();
                            log.debug("read...{}", channel.getRemoteAddress());
                            // 写入buffer
                            channel.read(buffer);
                            // buffer切换回可读模式
                            buffer.flip();
                            // 打印buffer里面的内容
                            debugAll(buffer);
                        }
                    }
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        }
    }
}
~~~

这四段代码按便签原样保留。原便签省略了部分 imports，log、@Slf4j 和 debugAll() 依赖课程工程里的配置或辅助代码。独立运行可以用前面的换行回显示例。

## 5. BIO、非阻塞 I/O、多路复用和 AIO

用两个阶段看 I/O 会更清楚。**先等数据就绪，再把已就绪的数据复制到接收缓冲区。**

| 模型 | 等待阶段 | 谁拿结果 |
| --- | --- | --- |
| 阻塞 I/O | 调用 read() 后，数据未就绪时调用线程等在这里 | read() 返回时应用拿到字节 |
| 非阻塞 I/O | 暂无数据就返回，应用决定何时再试 | 下一次 read() 还是由应用主动发起；无节制轮询会浪费 CPU |
| I/O 多路复用 | select() 可以集中等待多个连接的就绪事件 | 应用拿到就绪通知后调用 read()，一次读取仍可能只拿到部分字节 |
| 信号驱动 I/O | 操作系统用信号通知资源就绪 | 应用收到通知后再发起读取；这是课程里的系统级模型对照 |
| 异步 I/O（AIO） | 应用先提交读取请求 | I/O 完成后，应用通过回调收到完成结果，或用 Future 取得结果 |

同步和异步看的是**谁发起获取、什么时候通知结果**，回调式 AIO 的通知关注「操作已经完成」。线程数量取决于平台和实现。Java NIO 的 Selector 多路复用通知的是「现在可以尝试读取」，所以仍由应用执行 read()。需要注意，Java 非阻塞指这些通道调用不会为等待连接或数据就绪长期停住，实际系统调用和内存搬运依然需要时间。 [Selector API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/Selector.html) · [Java 异步通道 API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/AsynchronousSocketChannel.html)

![网络通道的阻塞模式](/media/netty/netty-02/05-blocking-mode.png)

*图 5 · 阻塞式 accept() 和 read() 会等待接入或可读条件。图里的线程栈容量是课程举例，实际值随平台和 JVM 配置变化。*

![网络通道的非阻塞模式](/media/netty/netty-02/06-nonblocking-mode.png)

*图 6 · 没有待接收的连接，非阻塞 accept() 可以返回 null；没有当前可读字节，非阻塞 read() 可以返回 0。*

![Selector 多路复用示意](/media/netty/netty-02/07-multiplexing.png)

*图 7 · 一个线程等待多个网络通道的就绪事件，再去做具体的接入、读或写。*

![课程整理的 select() 返回场景](/media/netty/netty-02/08-select-return.png)

*图 8 · 可以从就绪、wakeup()、关闭 Selector、线程被中断四种正常情况理解，图里的平台 Bug 不属于 API 语义。*

![阻塞读取与多路复用的数据路径](/media/netty/netty-02/09-blocking-vs-select.png)

*图 9 · 左侧在各自的操作上等待；右侧先集中等待事件，再执行实际数据读取。*

![异步读取的原始课程截图](/media/netty/netty-02/10-async-io-original.png)

*图 10 · 异步 I/O 把「提交读取」和「读取完成后的通知」分开。*

![原便签保存的异步 I/O 示意图](/media/netty/netty-02/11-async-io-detail.png)

*图 11 · 提交时带上缓冲区和回调，完成通知发生在数据已经读入之后。*

## 6. 文件发送与零拷贝

这里用 **普通文件 → 网络 socket** 作为共同场景。页缓存是操作系统管理的物理页，堆缓冲区和直接缓冲区都在进程可访问的用户态地址空间。映射让用户态访问同一批文件页。

| 路径 | 文件字节走哪里 | 常见的数据搬运 |
| --- | --- | --- |
| 普通 read + write，使用直接缓冲区 | 页缓存 → 用户缓冲区 → 内核网络发送缓冲区 | 两次 CPU 拷贝。文件未缓存时还要从存储加载，发送时网卡还要取数据 |
| mmap + write | 用户地址映射源文件页，write 再把字节交给内核网络发送路径 | 省掉先读一份到独立用户缓冲区的拷贝，普通 write 仍有拷贝 |
| sendfile 优化路径 | 应用交给内核源和目标文件描述符，内核负责传输 | 避免经过用户缓冲区。支持散布/聚集 DMA 等条件时，网卡可以直接从源页读取，CPU 无需复制整份文件内容 |

~~~text
read + write   文件页缓存 ── CPU 拷贝 ──► 直接缓冲区 ── CPU 拷贝 ──► 发送缓冲区 ──► 网卡
mmap + write   文件页缓存 ────────────── CPU 拷贝 ──────────────► 发送缓冲区 ──► 网卡
                    ▲
                    └── 用户态通过虚拟地址访问同一批页
sendfile       文件页缓存 ── 内核发送路径引用文件页，合适时由网卡 DMA 取数据 ──► 网卡
~~~

要区分三件事：

1. **allocateDirect() 与 mmap 各省一步。** 堆外直接缓冲区省掉常见 OpenJDK I/O 路径中的堆与临时直接缓冲区之间的搬运。普通 read() 仍把内核页缓存的数据拷到直接缓冲区。mmap 映射文件页，省掉读入独立用户缓冲区这一步。
2. **调用次数、边界来回和线程切换要分开数。** 一次 read() 和一次 write() 是两个系统调用，每次正常调用都有进入内核和返回用户态。网卡之后通过 DMA 取数据，可以在后台发生；它不等于 Java 线程又执行了一次系统调用。传统示意图常把磁盘、网卡 DMA 和两次 CPU 拷贝统称为四次搬运。页缓存命中时，磁盘那步可能早就完成了。
3. **零拷贝的收益看数据路径。** 省掉整份文件的 CPU 拷贝可以减少内存带宽和 CPU 缓存压力，仍有系统调用、协议处理和设备传输等工作。能否使用优化由平台、目标类型、文件系统和实际网络路径决定。课程图是概念示意，适用范围不能简单按「只适合小文件」划分。macOS + OpenJDK 8 上，课里文件到文件的 transferTo() 通常会退回到映射源文件再写目标文件；文件到 socket 才符合 macOS sendfile 的目标类型。 [FileChannel API](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/FileChannel.html) · [Linux sendfile(2)](https://man7.org/linux/man-pages/man2/sendfile.2.html) · [OpenJDK 8 macOS 分支](https://github.com/openjdk/jdk8u/blob/master/jdk/src/solaris/native/sun/nio/ch/FileChannelImpl.c#L178-L197)

![传统的文件读入数组再通过 socket 写出](/media/netty/netty-02/12-traditional-file-to-socket.png)

*图 12 · 应用先读文件，再把接收缓冲区里的内容写给 socket。*

![传统发送路径的磁盘和网卡搬运](/media/netty/netty-02/13-traditional-io-stages.png)

*图 13 · 内存中的 CPU 拷贝与设备 DMA 应分开数，文件已缓存时可以省掉当次磁盘加载。*

![课程对传统 IO 搬运次数的归纳](/media/netty/netty-02/14-traditional-io-count.png)

*图 14 · 计数前先说明口径。图中的示意包含设备搬运；单独比较系统调用和 CPU 拷贝时，按上面的表格理解。*

![课程的直接缓冲区优化对照](/media/netty/netty-02/15-direct-buffer-io.png)

*图 15 · allocateDirect() 仍会创建用户态堆外缓冲区。把文件页映射进用户地址空间，需要使用 mmap 一类的映射操作。*

![sendfile 在内核中传输文件内容的示意](/media/netty/netty-02/16-sendfile-kernel-path.png)

*图 16 · 文件到 socket 可以避免先读到 JVM 缓冲区。是否在内核里再复制一次取决于实际路径。*

![sendfile 引用文件页并由网卡 DMA 发送](/media/netty/netty-02/17-sendfile-dma.png)

*图 17 · 支持时，发送路径可引用原文件页，网卡直接读取页里的数据。CPU 仍参与控制和协议处理。*

## 7. 课后自测

1. 某 SocketChannel 既可读又可写，看到一条 Key 能判断它只有一种事件吗？
2. 接收端用换行拆消息，第一次收到 A\nB，第二次收到 C\n。两次各应输出什么？
3. 非阻塞 write() 写了 100 字节，还有 300 字节剩余。下一次可写事件应该从哪里开始写？何时取消关注？
4. Boss 把新连接交给 Worker 时，为什么应该先把注册任务入队，再 wakeup()？
5. allocateDirect() 和 mmap 各省的是哪次拷贝？

**参考答案**

1. 不能。就绪事件是位集合，一个 Key 可以同时有 READ 和 WRITE。
2. 第一次输出 A，保留 B；第二次拼成 BC\n，输出 BC。
3. 继续用同一个待发缓冲区，从 write() 推进后的 position 继续；hasRemaining() 为 false 时取消 OP_WRITE。
4. Worker 醒来就能从队列取到任务，注册也在 Worker 自己的线程里执行。
5. 直接缓冲区省掉堆与临时直接缓冲区之间的搬运；mmap 省掉文件页缓存到独立用户缓冲区的复制。
