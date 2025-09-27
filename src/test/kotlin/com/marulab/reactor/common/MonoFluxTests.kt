package com.marulab.reactor.common

import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux
import reactor.core.scheduler.Scheduler
import reactor.core.scheduler.Schedulers
import java.util.function.Consumer
import java.util.function.Function

class MonoFluxTests {
    @Test
    fun testSubscribe() {
        Flux.just("blue", "yellow", "red")
            .subscribe { color -> println(color) }
    }

    @Test
    fun testSubscribeOn() {
        val schedulerA: Scheduler = Schedulers.newParallel("Scheduler A")
        val schedulerB = Schedulers.newParallel("Scheduler B")
        val colors = Flux.just("blue", "yellow", "red")
            .subscribeOn(schedulerA)
            .map { color ->
                val newColor = "${Thread.currentThread().name}: $color 13"
                println(newColor)
                newColor
            }
            .publishOn(schedulerA)
            .subscribeOn(schedulerB)
            .map { color ->
                val newColor = "${Thread.currentThread().name}: $color + 99"
                println(newColor)
                newColor
            }
            .publishOn(schedulerA)
        colors.subscribeOn(schedulerB).blockLast()
    }

    @Test
    fun zip() {
        val colors1: Flux<String> = Flux.just("blue", "red")
        val colors2: Flux<String> = Flux.just("black", "white")

        Flux.zip(colors1, colors2)
            .subscribeOn(Schedulers.boundedElastic())
            .subscribe { tuple ->
                println("color1: ${tuple.t1} color2: ${tuple.t2}")
            }
    }

    @Test
    fun merge() {
        val colors1: Flux<String> = Flux.just("blue", "red")
        val colors2: Flux<String> = Flux.just("black", "white")

        Flux.merge(colors1, colors2)
            .subscribe { s ->
                println("color: $s")
            }
    }

    @Test
    fun doOnEach() {
        Flux.just("blue", "red")
            .doOnEach { s -> println(s.get()) }
            .subscribe()
    }

    @Test
    fun doOnFinally() {
        val colors = Flux.just("blue", "red")
            .doFinally { println("ALL OVER") }
        colors.subscribe { s -> println(s) }
    }

    @Test
    fun doOnCancel() {
        val colors = Flux.just("blue", "red", "white")
            .doOnCancel { println("Подписка отменена!") }
        // Подписка на Flux с использованием doOnSubscribe
        colors
            .doOnSubscribe { subscription ->
                // Сохраняем ссылку на подписку, если нужно
                println("Подписка начата")
            }
            .subscribe(
                { color ->
                    println("COLOR: $color")
                    if (color == "red") {
                        // Прекращаем подписку, когда получаем "red"
                        throw RuntimeException("Отмена подписки") // Исключение для отмены
                    }
                },
                { error -> println("Ошибка: $error") },
                { println("Завершено") }
            )
    }

    @Test
    fun onErrorReturnExample() {
        val fluxCalc = Flux.just(-1, 0, 1)
            .map(Function { i: Int? -> "10 / " + i + " = " + (10 / i!!) })
            .onErrorReturn(ArithmeticException::class.java, "Division by 0 not allowed")

        fluxCalc.subscribe(
            Consumer { value: String? -> println("Next: $value") },
            Consumer { error: Throwable? -> System.err.println("Error: $error") })
    }
}