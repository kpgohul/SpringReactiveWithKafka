package com.gohul.spring_reactive_kafka.Section4.transaction_demo_app;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@AllArgsConstructor
@NoArgsConstructor
@Getter @Setter
public class TransferEvent {

    private String key;
    private String fromAccount;
    private String toAccount;
    private String amount;
    private Runnable runnable;


    public Runnable acknowledge(){
        return runnable;
    }

}
