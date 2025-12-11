#include<stdio.h>
#include<stdlib.h>
#include<unistd.h>
#include<string.h>
#include<errno.h>
#include<arpa/inet.h>
#include<pthread.h>
#include"threadpool.h"
struct SockInfo
{
    struct sockaddr_in addr;
    int fd;
};

typedef struct PoolInfo
{
    Threadpool*p;
    int fd;
}PoolInfo;


void working(void*arg);
void acceptConn(void*arg);

int main()
{
    //创建监听的套接字
    int fd=socket(AF_INET,SOCK_STREAM,0);
    if(fd==-1)
    {
        perror("socket");
        return -1;
    }

    //结构体用来存储服务器的IP以及端口等信息，并与监听的套接字绑定
    struct sockaddr_in saddr;
    saddr.sin_family=AF_INET;//必须与socket()的协议族一致
    saddr.sin_port=htons(9999);//要绑定的端口号
    //必须是大端序，因此赋值时需用htons()函数转换将主机字节序的 16 位整数转为网络字节序
    saddr.sin_addr.s_addr=INADDR_ANY;//存储 IPv4 地址
    int ret=bind(fd,(struct sockaddr*)&saddr,sizeof(saddr));//绑定
    //将套接字（fd）与IP+端口（saddr）关联（让客户端能通过这个 IP + 端口找到服务端）

    if(ret==-1)
    {
        perror("bind");
        return -1;

    }

    //设置监听
    ret=listen(fd,128);
    if(ret==-1)
    {
        perror("listen");
        return -1;
    }

    //创建线程池
    Threadpool *pool=threadpoolCreate(3,8,100);
    PoolInfo*info=(PoolInfo*)malloc(sizeof(PoolInfo));
    info->p=pool;
    info->fd=fd;
    threadPoolAdd(pool,acceptConn,info);

    pthread_exit(NULL);
    return 0;
}
void acceptConn(void *arg)
{

    PoolInfo* poolInfo=(PoolInfo*)arg;
    //阻塞并等待客户端的连接
    //结构体用来存储与服务器通信的客户端的IP、端口等信息
    
    int addrlen=sizeof(struct sockaddr_in);
    while(1)
    {
        struct SockInfo* pinfo;
        pinfo=(struct SockInfo*)malloc(sizeof(struct SockInfo));
        pinfo->fd=accept(poolInfo->fd,(struct sockaddr*)&pinfo->addr,&addrlen);
        if(pinfo->fd==-1)
        {
            perror("accept");
            break;
        }
        //添加通信的任务
        threadPoolAdd(poolInfo->p,working,pinfo);
    }

    close(poolInfo->fd);
    
}
void working(void*arg)
{
    struct SockInfo*pinfo=(struct SockInfo*)arg;
    //连接建立成功，打印客户端的IP和端口信息
    char ip[32];
    printf("客户端的IP：%s，端口:%d\n",inet_ntop(AF_INET,&pinfo->addr.sin_addr.s_addr,ip ,sizeof(ip)),ntohs(pinfo->addr.sin_port));
    //通信
    while(1)
    {
        //接受数据recv
        char buff[1024];
        int len=recv(pinfo->fd,buff,sizeof(buff),0);
        //cfd为接受数据的客户端的套接字
        if(len>0)
        {
            printf("client say:%s\n",buff);
            send(pinfo->fd,buff,len,0);
        }
        else if(len==0)
        {
            printf("客户端已经断开连接！");
            break;
        }
        else{
            perror("recv");
            break;
        }

    }
    //关闭文件描述符
    close(pinfo->fd);
}