package org.janobaf2;

import lombok.extern.java.Log;

@Log
public class Main {
    public static void main(String[] args) {
        final ReactiveStream<String> stringReactiveStream = new ReactiveStream<>(); //publisher
        final ReactiveStream<Integer> intReactiveStream = new ReactiveStream<>(); //publisher

        final String subsName= "Subscriber1";
        final String subsName2= "Subscriber2";
        final String subsName3= "Subscriber3";
        final String subsName4= "Subscriber4";

        //subscriber  for StringStream
        final Subscriber<String> strSubs1 = new SubscriberImpl<>(
                str-> "Lenght : " + str.length(),
                subsName
        );

        final Subscriber<String> strSubs2 = new SubscriberImpl<>(
                str-> "UpperCase : " + str.toUpperCase(),
                subsName2
        );
        //subscriber  for Integer Stream

        final Subscriber<Integer> intSubs3 = new SubscriberImpl<>(
                num -> "Value : "+ num,
                subsName3
        );
        final Subscriber<Integer> intSubs4 = new SubscriberImpl<>(
                num -> "Square: " +  (num * num ),
                subsName4
        );

        stringReactiveStream
                .subscribe(strSubs1)
                .subscribe(strSubs2);
        intReactiveStream
                .subscribe(intSubs3)
                .subscribe(intSubs4);

        log.info("-----[STRINGS]-----");
        stringReactiveStream.emit("Hola");
        stringReactiveStream.emit("This is a Subscriber");
        stringReactiveStream.emit("janobaf2");
        log.info("-----[INTEGER]-----");

        intReactiveStream.emit(5);
        intReactiveStream.emit(10);

        stringReactiveStream.unSubscribe(strSubs2);
        intReactiveStream.unSubscribe(intSubs4);
    }
}