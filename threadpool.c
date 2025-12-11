//函数的定义
#include"threadpool.h"
#include<pthread.h>
#include<stdlib.h>
#include<stdio.h>
#include<string.h>
#include<unistd.h>


const int NUMBER=2;
//任务结构体
typedef struct Task
{
    void (*function)(void* arg);
    void* arg;
}Task;
//线程池结构体
struct Threadpool
{
    //任务队列
    Task* taskQ;//是一个结构体类型的指针，指向一块内存地址，这块内存存储的是任务队列中的任务
    int queueCapacity;//容量
    int queueSize;//当前任务数量
    int queueFront;//对头
    int queueRear;//队尾

    pthread_t managerID;//管理者线程ID
    pthread_t* threadIDs;//指针类型，指向一块内存地址，这块内存存储所有工作的线程ID，动态分配
    //比预先分配一块固定的内存更节省
    int minNum;//最小线程数
    int maxNum;//最大线程数
    int busyNum;//忙的线程个数
    int liveNum;//存活线程个数
    int exitNum;//要杀死的线程的个数
    pthread_mutex_t mutexPool;//锁整个线程池
    pthread_mutex_t mutexBusy;//锁BusyNum变量

    int shutdown;   //是不是要销毁线程池，销毁就是1，不消销毁就是0

    //条件变量，阻塞消费者和生产者
    pthread_cond_t notFull;//任务队列是不是空
    pthread_cond_t notEmpty;//任务队列是不是满

};


//创建线程池并初始化
Threadpool *threadpoolCreate(int min,int max,int queueSize)
{
    //创建线程池并分配内存空间，存储控制信息
    Threadpool *pool=(Threadpool*)malloc(sizeof(Threadpool));
    do
    {
        if(pool==NULL)
        {
            printf("线程池内存创建失败！");
            break;
        }
        //线程池结构体成员的初始化

        //用malloc函数分配一块内存地址，大小为pthread_t的字节大小*max,(max为最大线程数)
        //用来存储所有的消费者线程ID
        pool->threadIDs=(pthread_t*)malloc(sizeof(pthread_t)*max);
        if(pool->threadIDs==NULL)
        {
            printf("消费者ID存储内存创建失败！");
            break;
        }
        //利用memset函数给这块内存内存空间初始化，初始化的值为0
        memset(pool->threadIDs,0,sizeof(pthread_t)*max);

        pool->minNum=min;
        pool->maxNum=max;
        pool->liveNum=min;
        pool->exitNum=0;
        //初始化互斥锁、条件变量
        if(pthread_mutex_init(&pool->mutexPool,NULL)!=0||
        pthread_mutex_init(&pool->mutexBusy,NULL)!=0||
        pthread_cond_init(&pool->notEmpty,NULL)!=0||
        pthread_cond_init(&pool->notFull,NULL)!=0)
        {
            printf("互斥锁内存创建失败！");
            break;
        }

        //任务对列

        pool->taskQ=(Task*)malloc(sizeof(Task)*queueSize);
        pool->queueCapacity=queueSize;
        pool->queueSize=0;
        pool->queueFront=0;
        pool->queueRear=0;

        pool->shutdown=0;

        //创建线程
        pthread_create(&pool->managerID,NULL,manager,pool);
        for(int i=0;i<min;i++)
        {
            pthread_create(&pool->threadIDs[i],NULL,worker,pool);
        }
        return pool;

    } while (0);
    
    //如果创建内存失败，通过break退出do while循环，并释放已经创建的内存资源
    if(pool->threadIDs)
    {
        free(pool->threadIDs);
    }
    if(pool->taskQ)
    {
        free(pool->taskQ);
    }
    if(pool)
    {
        free(pool);
    }

    return NULL;
}
//消费者线程的工作指南
void* worker(void*arg)
{
    Threadpool*pool=(Threadpool*)arg;

    while(1)
    {
        pthread_mutex_lock(&pool->mutexPool);
        //判断当前任务队列是否为空
        while(pool->queueSize==0&&!pool->shutdown)
        {
            //阻塞工作线程
            pthread_cond_wait(&pool->notEmpty,&pool->mutexPool);
            //判断是不是要销毁线程
            if(pool->exitNum>0)
            {
                pool->exitNum--;
                if(pool->liveNum>pool->minNum)
                {
                    pool->liveNum--;
                    pthread_mutex_unlock(&pool->mutexPool);
                    threadExit(pool);
                }
                
            }
        }
        //判断线程是是否为关闭状态
        if(pool->shutdown)
        {
            pthread_mutex_unlock(&pool->mutexPool);
            threadExit(pool);
        }
        //如果没有关闭，开始消费,从任务队列中取出一个任务
        Task task;//定义一个任务类型的变量
        task.function=pool->taskQ[pool->queueFront].function;
        task.arg=pool->taskQ[pool->queueFront].arg;
        //移动头节点
        pool->queueFront=(pool->queueFront+1)%pool->queueCapacity;
        pool->queueSize--;
        //解锁
        pthread_cond_signal(&pool->notFull);

        pthread_mutex_unlock(&pool->mutexPool);
        printf("thread %ld start working...\n",pthread_self());
        pthread_mutex_lock(&pool->mutexBusy);
        pool->busyNum++;
        pthread_mutex_unlock(&pool->mutexBusy);
        task.function(task.arg);
        free(task.arg);
        task.arg=NULL;
        printf("thread %ld start working...\n",pthread_self());


        pthread_mutex_lock(&pool->mutexBusy);
        pool->busyNum--;
        pthread_mutex_unlock(&pool->mutexBusy);
    }
    return NULL;
}

void*manager(void*arg)
{
    Threadpool* pool=(Threadpool*)arg;
    while(!pool->shutdown)
    {
        //每隔3秒钟检测一次
        sleep(3);
        //取出线程池中任务的数量和当前线程的是数量
        pthread_mutex_lock(&pool->mutexPool);
        int queueSize=pool->queueSize;
        int liveNum=pool->liveNum;
        pthread_mutex_unlock(&pool->mutexPool);

        //取出忙的线程数量
        pthread_mutex_lock(&pool->mutexBusy);
        int busyNum=pool->busyNum;

        pthread_mutex_unlock(&pool->mutexBusy);



        //线程的添加
        //任务的个数>存活的线程个数&&存活的线程数<最大线程数
        if(queueSize>liveNum-busyNum&&liveNum<pool->maxNum)
        {
            pthread_mutex_lock(&pool->mutexPool);
            int counter=0;
            
            for(int i=0;i<pool->maxNum&&counter<NUMBER
                &&pool->liveNum<pool->maxNum;i++)
            {
                if(pool->threadIDs[i]==0)
                {
                    pthread_create(&pool->threadIDs[i],NULL,worker,pool);
                    counter++;
                    pool->liveNum++;
                }
                
            }
            pthread_mutex_unlock(&pool->mutexPool);
        }
        //线程的销毁
        //忙的线程*2<存活的线程数&&存活的线程数>最小线程数
        if(busyNum*2<liveNum&&liveNum>pool->minNum)
        {
            pthread_mutex_lock(&pool->mutexPool);
            pool->exitNum=NUMBER;
            pthread_mutex_unlock(&pool->mutexPool);
            //让工作线程自杀
            for(int i=0;i<NUMBER;i++)
            {
                pthread_cond_signal(&pool->notEmpty);
                
            }
        }
    }
    return NULL;
}

void threadExit(Threadpool* pool)
{
    pthread_t tid=pthread_self();
    for(int i=0;i<pool->maxNum;i++)
    {
        if(pool->threadIDs[i]==tid)
        {
            pool->threadIDs[i]=0;
            printf("threadExit() called,%ld exiting...\n",tid);

        }
    }
    pthread_exit(NULL);
}


//添加任务函数
void threadPoolAdd(Threadpool*pool,void(*func)(void*),void*arg)
{
    pthread_mutex_lock(&pool->mutexPool);
    while(pool->queueSize==pool->queueCapacity&&!pool->shutdown)
    {
        //阻塞生产者线程
        pthread_cond_wait(&pool->notFull,&pool->mutexPool);
    }
    if(pool->shutdown)
    {
        pthread_mutex_unlock(&pool->mutexPool);
        return;
    }
    //添加任务
    pool->taskQ[pool->queueRear].function=func;
    pool->taskQ[pool->queueRear].arg=arg;
    pool->queueRear=(pool->queueRear+1)%pool->queueCapacity;
    pool->queueSize++;
    pthread_cond_signal(&pool->notEmpty);



    pthread_mutex_unlock(&pool->mutexPool);
}


int ThreadPoolBusyNum(Threadpool*pool)
{
    pthread_mutex_lock(&pool->mutexBusy);
    int busyNum=pool->busyNum;
    pthread_mutex_unlock(&pool->mutexBusy);
    return busyNum;
}

int ThreadPoolAliveNum(Threadpool*pool)
{
    pthread_mutex_lock(&pool->mutexPool);
    int liveNum=pool->liveNum;
    pthread_mutex_unlock(&pool->mutexPool);
    return liveNum;
}

//销毁线程池
int threadPoolDestroy(Threadpool*pool)
{
    if(pool==NULL)
    {
        return -1;
    }

    //关闭线程池
    pool->shutdown=1;
    //阻塞回收管理者线程
    pthread_join(pool->managerID,NULL);
    //唤醒阻塞的消费者线程
    for(int i=0;i<pool->liveNum;i++)
    {
        pthread_cond_signal(&pool->notEmpty);
    }
    //释放堆内存
    if(pool->taskQ)
    {
        free(pool->taskQ);
    }
    if(pool->threadIDs)
    {
        free(pool->threadIDs);
    }
    
    pthread_mutex_destroy(&pool->mutexPool);
    pthread_mutex_destroy(&pool->mutexBusy);
    pthread_cond_destroy(&pool->notEmpty);
    pthread_cond_destroy(&pool->notFull);
    free(pool);
    pool=NULL;
    return 0;
}