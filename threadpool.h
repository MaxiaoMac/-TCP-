
//头文件添加函数的声明
typedef struct Threadpool Threadpool;
//创建线程池并初始化
Threadpool *threadpoolCreate(int min,int max,int queueSize);

//销毁线程池
int threadPoolDestroy(Threadpool*pool);

//给线程池添加任务

void threadPoolAdd(Threadpool*pool,void(*func)(void*),void*arg);

//获取线程池中工作的线程个数

int threadPoolBusyNum(Threadpool*pool);


//获取线程池中活着的线程个数
int threadPoolAliveNum(Threadpool*pool);


///////////////////////////////////////
void*worker(void*arg);//消费者线程的动作
void*manager(void*arg);//管理者线程的动作
void threadExit(Threadpool*pool);