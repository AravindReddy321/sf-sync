package com.dev.sfsync.config;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.VirtualThreadTaskExecutor;

import java.util.concurrent.*;

@Configuration
public class ExecutorConfig {

    @Bean(destroyMethod = "close")
    public ExecutorService virtualThreadExecutorService(){
        return Executors.newVirtualThreadPerTaskExecutor();
    }

    @Bean(name = "delayedExecutor")
    public Executor delayedExecutor(ExecutorService virtualThreadExecutorService){
        return CompletableFuture.delayedExecutor(10, TimeUnit.SECONDS, virtualThreadExecutorService);
    }

    @Bean(name = "virtualThreadTaskExecutor")
    public VirtualThreadTaskExecutor virtualThreadTaskExecutor(){
        return new VirtualThreadTaskExecutor();
    }
}
