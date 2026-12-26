---
title: "Netty 第三课 · Netty 入门"
date: 2026-12-26 16:00:03
categories:
  - Java
tags:
  - Netty
disableNunjucks: true
---

Netty 学习笔记 · [第 1 课](/posts/netty-01/) · [第 2 课](/posts/netty-02/) · **第 3 课**

按原便签顺序整理。文中的 Java 代码保留课堂原样，示例里的 imports、日志配置和辅助函数沿用课程工程。

上一课讲了 Selector 网络编程，见 [Netty 第二课 · Java NIO 网络编程](/posts/netty-02/)。

## 1. Netty 的优势
netty是基于nio来完成的
nio开发的缺点：
nio需要自己构建协议
解决tcp传输问题，如黏包，半包
epoll空轮询导致cpu 100%

Netty 封装了事件循环、连接生命周期和编解码的常用流程。应用仍需选定消息协议和帧边界。便签提到的空轮询是某些版本或环境下的 Selector 问题。


> 🔴 **我的理解**
>
> **eventloop=线程+selector(selector负责监听多个channel会发生的事件，然后让线程进行处理)**

## 2. NioEventLoop 与任务队列
在 Netty 的 NIO 实现中，可以把一个 NioEventLoop 理解为 一个线程 + 一个 Selector + 一个任务队列。同一个线程循环处理两类工作：


| 工作来源 | 里面有什么 | 例子 |
| --- | --- | --- |
| Selector.selectedKeys() | 已就绪的 Channel 对应的 SelectionKey | OP_READ 就绪后，线程尝试读取客户端数据 |
| 任务队列 | 等待执行的 Runnable | Boss 把「注册新客户端 Channel」提交给 Worker |


一条新连接的处理过程
纯文本

跨线程注册：Boss accept() → 注册任务入队 → 必要时唤醒 Worker → Worker 注册 Channel
后续读数据：Selector 返回 OP_READ → Worker 调用 read() → 触发 Pipeline 的读事件
跨线程注册时，Worker 从任务队列拿到注册代码。客户端后来发数据时，Worker 从 selectedKeys() 拿到就绪信息，直接处理 OP_READ。如果选中的 EventLoop 就是当前线程，注册可以直接执行。
EventLoop 对象在创建组时就已分配，它的线程通常在首次提交任务时启动。一条连接绑定一个 EventLoop，同一个 EventLoop 可以管理多条连接。

![Channel、Handler、Pipeline 和 EventLoop 的关系](/media/netty/netty-03/01-netty-components.png)

*图 1 · Channel、Handler、Pipeline 和 EventLoop 的关系*

![跨线程注册任务如何交给 Worker](/media/netty/netty-03/02-registration-task.png)

*图 2 · 跨线程注册任务如何交给 Worker*

![Boss 接入客户端到 Worker 读取数据的时序](/media/netty/netty-03/03-boss-worker-sequence.png)

*图 3 · Boss 接入客户端到 Worker 读取数据的时序*

## 3. HelloServer 和 HelloClient

### 服务端代码

~~~java
public class HelloServer {
    public static void main(String[] args) {
        // 1. 启动器，负责组装 netty 组件，启动服务器
        new ServerBootstrap()
            // 2. BossEventLoop, WorkerEventLoop(selector,thread), group 组
            .group(new NioEventLoopGroup())
            // 3. 选择 服务器的 ServerSocketChannel 实现
            .channel(NioServerSocketChannel.class) // OIO BIO
            // 4. boss 负责处理连接 worker(child) 负责处理读写，决定了 worker(child) 能执行哪些操作（handler）
            .childHandler(
                    // 5. channel 代表和客户端进行数据读写的通道 Initializer 初始化，负责添加别的 handler
                new ChannelInitializer<NioSocketChannel>() {
                @Override
                protected void initChannel(NioSocketChannel ch) throws Exception {
                    // 6. 添加具体 handler
                    ch.pipeline().addLast(new LoggingHandler());
                    ch.pipeline().addLast(new StringDecoder()); // 将 ByteBuf 转换为字符串
                    ch.pipeline().addLast(new ChannelInboundHandlerAdapter() { // 自定义 handler
                        @Override // 读事件
                        public void channelRead(ChannelHandlerContext ctx,Object msg) throws Exception {
                            System.out.println(msg); // 打印上一步转换好的字符串
                        }
                    });
                }
            })
            // 7. 绑定监听端口
            .bind(8080);
    }
}
~~~

![HelloServer 接收连接及处理数据的时序](/media/netty/netty-03/04-hello-server-sequence.png)

*图 4 · HelloServer 接收连接及处理数据的时序*

![EventLoop 对象创建与线程启动时机](/media/netty/netty-03/05-eventloop-start.png)

*图 5 · EventLoop 对象创建与线程启动时机*

### 客户端代码

~~~java
public class HelloClient {
    public static void main(String[] args) throws InterruptedException {
        // 1. 启动类
        new Bootstrap()
            // 2. 添加 EventLoop
            .group(new NioEventLoopGroup())
            // 3. 选择客户端 channel 实现,这样之后的handler就不能选择childHandler
            .channel(NioSocketChannel.class)
            // 4. 添加处理器
            .handler(new ChannelInitializer<NioSocketChannel>() {
                @Override // 在连接建立后被调用
                protected void initChannel(NioSocketChannel ch) throws Exception {
                    ch.pipeline().addLast(new StringEncoder());
                }
            })
            // 5. 连接到服务器
            .connect(new InetSocketAddress("localhost", 8080))
            .sync()
            .channel()
            // 6. 向服务器发送数据
            .writeAndFlush("hello, world");
    }
}
~~~

### 执行顺序

~~~mermaid
sequenceDiagram
    participant C as 客户端
    participant B as Boss EventLoop
    participant W as Worker EventLoop
    participant P as 客户端 Channel 的 Pipeline
    C->>B: 发起 TCP 连接
    B->>B: accept() 得到 NioSocketChannel
    B->>W: childGroup.register(child)
    W->>P: initChannel() 安装 Handler
    C->>W: 发送 hello, world
    W->>P: fireChannelRead(ByteBuf)
    P->>P: StringDecoder 解码，自定义 Handler 打印
~~~

- **启动监听**。AbstractBootstrap.bind() → initAndRegister() → 创建并注册 NioServerSocketChannel → doBind0() 绑定端口。ServerBootstrap.init() 配置接入处理器。 [AbstractBootstrap](https://netty.io/4.1/xref/io/netty/bootstrap/AbstractBootstrap.html#327)
- **Boss 接入**。NioEventLoop.processSelectedKey() → NioMessageUnsafe.read() → NioServerSocketChannel.doReadMessages() → accept()。监听 Channel 的 fireChannelRead(child) 把新连接交给 ServerBootstrapAcceptor。 [NioServerSocketChannel](https://netty.io/4.1/xref/io/netty/channel/socket/nio/NioServerSocketChannel.html#155)
- **注册到 Worker**。ServerBootstrapAcceptor 加入 childHandler，再调用 childGroup.register(child) → next().register(child)。换线程时由 execute() 提交注册任务，必要时启动线程。注册期间调用 ChannelInitializer.initChannel()。 [ServerBootstrap](https://netty.io/4.1/xref/io/netty/bootstrap/ServerBootstrap.html#229) · [AbstractChannel](https://netty.io/4.1/xref/io/netty/channel/AbstractChannel.html#477)
- **Worker 读数据**。NioByteUnsafe.read() → NioSocketChannel.doReadBytes() → 客户端 Pipeline.fireChannelRead(ByteBuf) → LoggingHandler → StringDecoder → 自定义 channelRead()。 [AbstractNioByteChannel](https://netty.io/4.1/xref/io/netty/channel/nio/AbstractNioByteChannel.html#139)

单参数 group(group) 等价于 group(group, group)。监听 Channel 和客户端 Channel 可能落到同一个 EventLoop，该线程会轮流处理 OP_ACCEPT 和 OP_READ。传入两个不同的组时，接入与读写由不同组的线程负责。客户端示例中的 initChannel() 是 Channel 初始化回调。连接是否成功，以 connect() 返回的 Future 为准。TCP 的消息边界仍按第二课的规则处理。


![HelloClient 的连接与发送顺序](/media/netty/netty-03/06-hello-client-sequence.png)

*图 6 · HelloClient 的连接与发送顺序*

## 4. EventLoop 组件

构造 NioEventLoopGroup(2) 时创建两个 EventLoop 对象。next() 负责选择，首次交付任务时才可能启动所选 EventLoop 的线程。Selector 的就绪 Key 触发 I/O，任务队列里的 Runnable 由同一个线程取出执行。

本质是一个单线程执行器（内部维护了一个Selector），里面的run方法处理不同channel的io可读等事件

EventLoopGroup是一组eventLoop，Channel一般会调用eventLoopGroup的register方法来绑定到其中一个EventLoop.后续这个channel的io事件交由这个EventLoop来进行处理（保证io事件处理的线程安全）

### 普通任务和定时任务

execute() 提交普通任务，scheduleAtFixedRate() 提交周期任务。示例用 group.next() 打印四次，可以观察两个 EventLoop 交替被选中。


~~~java
@Slf4j
public class TestEventLoop {
    public static void main(String[] args) {
        // 1. 创建事件循环组
        EventLoopGroup group = new NioEventLoopGroup(2); // io 事件，普通任务，定时任务
//        EventLoopGroup group = new DefaultEventLoopGroup(); // 普通任务，定时任务
        // 2. 获取下一个事件循环对象
        System.out.println(group.next());
        System.out.println(group.next());
        System.out.println(group.next());
        System.out.println(group.next());

        // 3. 执行普通任务
        /*group.next().execute(() -> {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
            log.debug("ok");
        });*/

        // 4. 执行定时任务
        group.next().scheduleAtFixedRate(() -> {
            log.debug("ok");
        }, 0, 1, TimeUnit.SECONDS);

        log.debug("main");
    }
}
~~~

### EventLoop 处理 I/O 事件

handler1 运行在连接的 I/O EventLoop。ctx.fireChannelRead(msg) 继续传播事件，指定了独立 group 的 handler2 由该组分配的执行器运行。这样可以把耗时处理移出 I/O 线程。若 handler2 最终消费 ByteBuf，应负责释放引用。


![多个 Channel 分配到 EventLoop 后各自保持绑定](/media/netty/netty-03/07-eventloop-channel-binding.png)

*图 7 · 多个 Channel 分配到 EventLoop 后各自保持绑定*

~~~java
public class EventLoopServer {
    public static void main(String[] args) {
        // 细分2：创建一个独立的 EventLoopGroup
        EventLoopGroup group = new DefaultEventLoopGroup();
        new ServerBootstrap()
                // boss 和 worker
                // 细分1：boss 只负责 ServerSocketChannel 上 accept 事件     worker 只负责 socketChannel 上的读写
                .group(new NioEventLoopGroup(), new NioEventLoopGroup(2))
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<NioSocketChannel>() {
                    @Override
                    protected void initChannel(NioSocketChannel ch) throws Exception {
                        ch.pipeline().addLast("handler1", new ChannelInboundHandlerAdapter() {
                            @Override                                         // ByteBuf
                            public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                                ByteBuf buf = (ByteBuf) msg;
                                log.debug(buf.toString(Charset.defaultCharset()));
                                ctx.fireChannelRead(msg); // 让消息传递给下一个handler
                            }
                        })
                        /**
                         * 这里需要有可能某个channel的读事件处理比较久，就会导致别的客户端channel没有及时处理，
                         * 所以这里可以采用异步的方式来进行处理，
                         * 这里的group就是处理可读事件的时候用这个group的线程来异步处理，而不是接收可读事件的wokerGroup
                         */
                        .addLast(group, "handler2", new ChannelInboundHandlerAdapter() {
                            @Override                                         // ByteBuf
                            public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                                ByteBuf buf = (ByteBuf) msg;
                                log.debug(buf.toString(Charset.defaultCharset()));
                            }
                        });
                    }
                })
                .bind(8080);
    }
}
~~~

## 5. Channel 组件

![Channel 的关闭、监听、读写相关操作](/media/netty/netty-03/08-channel-operations.png)

*图 8 · Channel 的关闭、监听、读写相关操作*

### 客户端 Channel 的连接结果

~~~java
public class EventLoopClient {
    public static void main(String[] args) throws InterruptedException {
        // 2. 带有 Future，Promise 的类型都是和异步方法配套使用，用来处理结果
        ChannelFuture channelFuture = new Bootstrap()
                .group(new NioEventLoopGroup())
                .channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<NioSocketChannel>() {
                    @Override // 在连接建立后被调用
                    protected void initChannel(NioSocketChannel ch) throws Exception {
                        ch.pipeline().addLast(new StringEncoder());
                    }
                })
                // 1. 连接到服务器
                // 异步非阻塞, main 发起了调用，真正执行 connect 是 nio 线程
                .connect(new InetSocketAddress("localhost", 8080)); // 1s 秒后

        // 2.1 使用 sync 方法同步处理结果
        /*channelFuture.sync(); // 阻塞住当前线程，直到nio线程连接建立完毕
        Channel channel = channelFuture.channel();
        log.debug("{}", channel);
        channel.writeAndFlush("hello, world");*/

        // 2.2 使用 addListener(回调对象) 方法异步处理结果
        channelFuture.addListener(new ChannelFutureListener() {
            @Override
            // 在 nio 线程连接建立好之后，会调用 operationComplete
            public void operationComplete(ChannelFuture future) throws Exception {
                Channel channel = future.channel();
                log.debug("{}", channel);
                channel.writeAndFlush("hello, world");
            }
        });
    }
}
~~~

### 正确关闭客户端 Channel

close() 发起关闭，closeFuture() 观察这条 Channel 何时关闭。监听器在关闭完成后执行清理，shutdownGracefully() 收尾 EventLoopGroup。


~~~java
public class CloseFutureClient {
    public static void main(String[] args) throws InterruptedException {
        NioEventLoopGroup group = new NioEventLoopGroup();
        ChannelFuture channelFuture = new Bootstrap()
                .group(group)
                .channel(NioSocketChannel.class)
                .handler(new ChannelInitializer<NioSocketChannel>() {
                    @Override // 在连接建立后被调用
                    protected void initChannel(NioSocketChannel ch) throws Exception {
//                        ch.pipeline().addLast(new LoggingHandler(LogLevel.DEBUG));
                        ch.pipeline().addLast(new StringEncoder());
                    }
                })
                .connect(new InetSocketAddress("localhost", 8080));
        System.out.println(channelFuture.getClass());
        Channel channel = channelFuture.sync().channel();
        log.debug("{}", channel);
        new Thread(()->{
            Scanner scanner = new Scanner(System.in);
            while (true) {
                String line = scanner.nextLine();
                if ("q".equals(line)) {
                    channel.close(); // close 异步操作 1s 之后
//                    log.debug("处理关闭之后的操作"); // 不能在这里善后
                    break;
                }
                channel.writeAndFlush(line);
            }
        }, "input").start();

        // 获取 CloseFuture 对象， 1) 同步处理关闭， 2) 异步处理关闭
        ChannelFuture closeFuture = channel.closeFuture();
        /*log.debug("waiting close...");
        closeFuture.sync();
        log.debug("处理关闭之后的操作");*/
        System.out.println(closeFuture.getClass());
        closeFuture.addListener((ChannelFutureListener) future -> {
            log.debug("处理关闭之后的操作");
            group.shutdownGracefully();
        });
    }
}
~~~

## 6. Future 和 Promise
jdk的 future 只能同步等待任务结束(成功或失败)才能获取结果
Betty future 可以同步等待任务结束获取结果，也可以异步监听得到结果，但是都要等到任务结束
netty promise 不仅有natty future的功能，而且脱离任务独立存在，只作为两个线程之间传递结果的容器

![JDK Future、Netty Future 和 Promise 对照](/media/netty/netty-03/09-future-promise.png)

*图 9 · JDK Future、Netty Future 和 Promise 对照*

| 类型 | 如何拿结果 | 谁完成结果 |
| --- | --- | --- |
| JDK Future | get() 可阻塞等待，也能用 isDone() 检查是否结束 | 执行任务的组件 |
| Netty Future | get() 或 sync() 可等待，addListener() 在完成时通知，getNow() 立即查看当前结果 | 执行任务的组件 |
| Netty Promise | 同样可以等待或监听，并提供 setSuccess() 与 setFailure() | 持有 Promise 的生产者 |

监听器收到的是完成通知，应检查 isSuccess() 或 cause()，再决定是否继续。试验中 1 / 0 会进入 setFailure()，等待方的 get() 会抛出带原始原因的 ExecutionException。 [JDK Future](https://docs.oracle.com/javase/8/docs/api/java/util/concurrent/Future.html) · [Netty Promise](https://netty.io/4.1/api/io/netty/util/concurrent/Promise.html)

### JDK Future

~~~java
@Slf4j
public class TestJdkFuture {
    public static void main(String[] args) throws ExecutionException, InterruptedException {
        // 1. 线程池
        ExecutorService service = Executors.newFixedThreadPool(2);
        // 2. 提交任务
        Future<Integer> future = service.submit(new Callable<Integer>() {
            @Override
            public Integer call() throws Exception {
                log.debug("执行计算");
                Thread.sleep(1000);
                return 50;
            }
        });
        // 3. 主线程通过 future 来获取结果
        log.debug("等待结果");
        log.debug("结果是 {}", future.get());
    }
}
~~~

### Netty Future

~~~java
@Slf4j
public class TestNettyFuture {
    public static void main(String[] args) throws ExecutionException, InterruptedException {
        NioEventLoopGroup group = new NioEventLoopGroup();
        EventLoop eventLoop = group.next();
        Future<Integer> future = eventLoop.submit(new Callable<Integer>() {
            @Override
            public Integer call() throws Exception {
                log.debug("执行计算");
                Thread.sleep(1000);
                return 70;
            }
        });
        // 同步等待
//        log.debug("等待结果");
//        log.debug("结果是 {}", future.get());

        // 异步监听
        future.addListener(new GenericFutureListener<Future<? super Integer>>(){
            @Override
            public void operationComplete(Future<? super Integer> future) throws Exception {
                log.debug("接收结果:{}", future.getNow());
            }
        });
    }
}
~~~

### Netty Promise

~~~java
@Slf4j
public class TestNettyPromise {
    public static void main(String[] args) throws ExecutionException, InterruptedException {
        // 1. 准备 EventLoop 对象
        EventLoop eventLoop = new NioEventLoopGroup().next();
        // 2. 可以主动创建 promise, 结果容器
        DefaultPromise<Integer> promise = new DefaultPromise<>(eventLoop);
        new Thread(() -> {
            // 3. 任意一个线程执行计算，计算完毕后向 promise 填充结果
            log.debug("开始计算...");
            try {
                int i = 1 / 0;
                Thread.sleep(1000);
                promise.setSuccess(80);
            } catch (Exception e) {
                e.printStackTrace();
                promise.setFailure(e);
            }

        }).start();
        // 4. 接收结果的线程
        log.debug("等待结果...");
        log.debug("结果是: {}", promise.get());
    }

}
~~~

## 7. Handler 和 Pipeline

每条 Channel 各有一条 Pipeline。入站从 head 向 tail，出站从 tail 向 head，各自经过感兴趣的 Handler。原例实际 addLast 的顺序是 h1 → h2 → h3 → h4 → h5 → h6。读事件依次打印 1、2、3。在 h3 调用 ctx.writeAndFlush() 会从 h3 的位置朝前找出站处理器，所以后面的 h4、h5、h6 不会打印。换成 ch.writeAndFlush() 从尾端发起，出站依次打印 6、5、4。h3 消费收到的 ByteBuf 时也应负责释放。 [ChannelPipeline API](https://netty.io/4.1/api/io/netty/channel/ChannelPipeline.html)

多个handler构成了一个pipeline

~~~java
@Slf4j
public class TestPipeline {
    public static void main(String[] args) {
        new ServerBootstrap()
                .group(new NioEventLoopGroup())
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<NioSocketChannel>() {
                    @Override
                    protected void initChannel(NioSocketChannel ch) throws Exception {
                        // 1. 通过 channel 拿到 pipeline
                        ChannelPipeline pipeline = ch.pipeline();
                        // 2. 添加处理器 head ->  h1 -> h2 ->  h4 -> h3 -> h5 -> h6 -> tail
                        pipeline.addLast("h1", new ChannelInboundHandlerAdapter(){
                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                                log.debug("1");
                                super.channelRead(ctx, msg);
                            }
                        });
                        pipeline.addLast("h2", new ChannelInboundHandlerAdapter(){
                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object name) throws Exception {
                                log.debug("2");
                                super.channelRead(ctx, name); // 将数据传递给下个 handler，如果不调用，调用链会断开 或者调用 ctx.fireChannelRead(student);
                            }
                        });

                        pipeline.addLast("h3", new ChannelInboundHandlerAdapter(){
                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                                log.debug("3");
                                ctx.writeAndFlush(ctx.alloc().buffer().writeBytes("server...".getBytes()));
//                                ch.writeAndFlush(ctx.alloc().buffer().writeBytes("server...".getBytes()));
                            }
                        });
                        pipeline.addLast("h4", new ChannelOutboundHandlerAdapter(){
                            @Override
                            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
                                log.debug("4");
                                super.write(ctx, msg, promise);
                            }
                        });
                        pipeline.addLast("h5", new ChannelOutboundHandlerAdapter(){
                            @Override
                            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
                                log.debug("5");
                                super.write(ctx, msg, promise);
                            }
                        });
                        pipeline.addLast("h6", new ChannelOutboundHandlerAdapter(){
                            @Override
                            public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
                                log.debug("6");
                                super.write(ctx, msg, promise);
                            }
                        });
                    }
                })
                .bind(8080);
    }
    @Data
    @AllArgsConstructor
    static class Student {
        private String name;
    }
}
~~~

## 8. ByteBuf
### ByteBuf 的创建和使用

~~~java
public class TestByteBuf {
    public static void main(String[] args) {

        ByteBuf buf = ByteBufAllocator.DEFAULT.buffer();
        System.out.println(buf.getClass());
        System.out.println(buf.maxCapacity());
        log(buf);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 32; i++) {
            sb.append("a");
        }
        buf.writeBytes(sb.toString().getBytes());
        log(buf);
    }

    public static void log(ByteBuf buffer) {
        int length = buffer.readableBytes();
        int rows = length / 16 + (length % 15 == 0 ? 0 : 1) + 4;
        StringBuilder buf = new StringBuilder(rows * 80 * 2)
                .append("read index:").append(buffer.readerIndex())
                .append(" write index:").append(buffer.writerIndex())
                .append(" capacity:").append(buffer.capacity())
                .append(NEWLINE);
        appendPrettyHexDump(buf, buffer);
        System.out.println(buf.toString());
    }
}
~~~

![ByteBuf 写入 32 字节前后的输出](/media/netty/netty-03/10-bytebuf-output.png)

*图 10 · ByteBuf 写入 32 字节前后的输出*

### ByteBuf 的组成

~~~text
0                  readerIndex             writerIndex                 capacity
├── 已读、可丢弃 ──┼───── 当前可读 ───────┼────── 当前可写 ──────────┤
~~~

readableBytes() = writerIndex − readerIndex。读取推进 readerIndex，写入推进 writerIndex。当前容量为 capacity()，可扩展上限为 maxCapacity()。截图里的具体分配器类型和容量是当时运行结果。


![ByteBuf 容量与读写指针示意](/media/netty/netty-03/11-bytebuf-layout.png)

*图 11 · ByteBuf 容量与读写指针示意*

### slice 与引用计数

bytebuf的slice切片，切片和原有的buf公用同一个内存，只是读写指针独立

~~~java
public class TestSlice {
    public static void main(String[] args) {
        ByteBuf buf = ByteBufAllocator.DEFAULT.buffer(10);
        buf.writeBytes(new byte[]{'a','b','c','d','e','f','g','h','i','j'});
        log(buf);

        // 在切片过程中，没有发生数据复制
        ByteBuf f1 = buf.slice(0, 5);
        // 引用计数+1，防止buf被误释放之后导致f1无法使用
        f1.retain();
        // 'a','b','c','d','e', 'x'
        ByteBuf f2 = buf.slice(5, 5);
        f2.retain();
        log(f1);
        log(f2);

        System.out.println("释放原有 byteBuf 内存");
        // 引用次数-1，但是f1.retain()+1了，所以还有一次引用
        buf.release();
        log(f1);

        // 自己减少引用次数
        f1.release();
        f2.release();
        /*System.out.println("========================");
        f1.setByte(0, 'b');
        log(f1);
        log(buf);*/
    }
}
~~~

两个切片各有自己的读写指针，并共享原缓冲区的底层存储。原例先取得两个 slice()，各 retain() 一次，引用计数从 1 到 3。释放原 buf 后降到 2，再依次释放 f1 和 f2，最终归零。需要切片独立持有一份引用时，也可以直接使用 retainedSlice()。 [ByteBuf API](https://netty.io/4.1/api/io/netty/buffer/ByteBuf.html)

## 9. 课后自测

1. Boss 与客户端连接共用一个 EventLoop 时，为什么慢读处理可能影响接入？
2. 为什么注册任务会进队列，而 OP_READ 通过 Selector 通知？
3. 在 h3 中调用 ctx.writeAndFlush()，原例后面的 h4、h5、h6 为什么没有执行？
4. 为什么原例释放 buf 后，f1 仍然可读？

**参考答案**

1. 同一个线程串行执行回调，前一个回调占用线程时，后一个就绪事件需要等。
2. 跨线程注册提交的是一段 Runnable，OP_READ 是操作系统给通道的就绪信息。
3. 出站传播从当前 ctx 向 head 查找，h4、h5、h6 位于 h3 之后。
4. 切片各自 retain()，原 buf 的 release() 只减掉它那一份引用。
