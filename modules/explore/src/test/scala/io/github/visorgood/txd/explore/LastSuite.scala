// Copyright 2026 Viacheslav Inozemtsev
// SPDX-License-Identifier: Apache-2.0

package io.github.visorgood.txd.explore

/** `Last`: the memo that keeps a frame from rebuilding what an earlier frame built. */
class LastSuite extends munit.FunSuite:

  test("a question asked again is answered from memory; the least recently asked is forgotten past the size") {
    var computed = List.empty[String]
    val last = Last[String, Int](2)(_ == _)
    def ask(key: String) = last(key) {
      computed = key :: computed
      key.length
    }
    assertEquals(List(ask("ab"), ask("ab"), ask("abc"), ask("ab"), ask("abcd"), ask("abc")), List(2, 2, 3, 2, 4, 3))
    // "ab" was asked after "abc", so "abc" was the one forgotten when "abcd" came.
    assertEquals(computed.reverse, List("ab", "abc", "abcd", "abc"))
  }

  test("a key too big to compare is compared by identity: an equal copy is another question") {
    var computed = 0
    val last = Last[Vector[Int], Int](1)(_ eq _)
    def ask(key: Vector[Int]) = last(key) {
      computed += 1
      key.sum
    }
    val big = Vector.range(0, 100000)
    assertEquals(ask(big) + ask(big), 2 * big.sum)
    assertEquals(computed, 1)
    val _ = ask(Vector.range(0, 100000))
    assertEquals(computed, 2)
  }
