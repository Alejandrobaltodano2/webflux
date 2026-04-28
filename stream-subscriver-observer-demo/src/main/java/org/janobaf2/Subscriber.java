package org.janobaf2;

public interface Subscriber <T>{
    void onNext(T item);
    String getName();
}
