<?php

declare(strict_types=1);

namespace IDCT\NATS\Tests\Unit;

use IDCT\NATS\Core\Subject;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * {@see Subject::matches()} against the rules of nats-server's `isSubsetMatchTokenized()` at v2.14.10.
 */
final class SubjectTest extends TestCase
{
    /**
     * s1 to s18 are the rows of nats-server's `TestIsSubsetMatch` (`server/sublist_test.go` at v2.14.10), in its
     * order: the filter is its `test`, the subject its `subject`. a1 to a15 pin what those rows leave open: a `>`
     * that needs one token, the token count, a filter as the subject, empty tokens and a `*` inside a token. e1 to e3
     * are the server's answer for an empty token under a `>` of the filter, which it does not look at. k1: the tokens
     * after a `*` of the filter are still compared; k2 is the positive row beside it.
     *
     * @return iterable<string, array{string, string, bool}>
     */
    public static function filtersAndSubjects(): iterable
    {
        yield 's1 foo.bar takes foo.bar' => ['foo.bar', 'foo.bar', true];
        yield 's2 > takes foo.*' => ['>', 'foo.*', true];
        yield 's3 *.* takes foo.*' => ['*.*', 'foo.*', true];
        yield 's4 foo.* takes foo.*' => ['foo.*', 'foo.*', true];
        yield 's5 foo.bar does not take foo.*' => ['foo.bar', 'foo.*', false];
        yield 's6 > takes foo.>' => ['>', 'foo.>', true];
        yield 's7 *.> takes foo.>' => ['*.>', 'foo.>', true];
        yield 's8 foo.> takes foo.>' => ['foo.>', 'foo.>', true];
        yield 's9 foo.bar does not take foo.>' => ['foo.bar', 'foo.>', false];
        yield 's10 foo.* does not take foo..bar' => ['foo.*', 'foo..bar', false];
        yield 's11 foo..bar does not take foo.*' => ['foo..bar', 'foo.*', false];
        yield 's12 foo.*bar does not take foo.bar' => ['foo.*bar', 'foo.bar', false];
        yield 's13 foo.** does not take foo.bar' => ['foo.**', 'foo.bar', false];
        yield 's14 foo.*bar takes foo.*bar' => ['foo.*bar', 'foo.*bar', true];
        yield 's15 foo.* takes foo.*bar' => ['foo.*', 'foo.*bar', true];
        yield 's16 foo.*bar does not take foo.*' => ['foo.*bar', 'foo.*', false];
        yield 's17 foo.bar* does not take foo.bar' => ['foo.bar*', 'foo.bar', false];
        yield 's18 foo.>bar does not take foo.bar' => ['foo.>bar', 'foo.bar', false];

        yield 'a1 foo.> does not take foo' => ['foo.>', 'foo', false];
        yield 'a2 foo.> takes foo.bar.baz' => ['foo.>', 'foo.bar.baz', true];
        yield 'a3 foo.* does not take foo.bar.baz' => ['foo.*', 'foo.bar.baz', false];
        yield 'a4 foo.* does not take foo.>' => ['foo.*', 'foo.>', false];
        yield 'a5 foo.* takes foo.bar' => ['foo.*', 'foo.bar', true];
        yield 'a6 foo does not take foo.bar' => ['foo', 'foo.bar', false];
        yield 'a7 foo.bar does not take foo' => ['foo.bar', 'foo', false];
        yield 'a8 foo.* does not take foo.' => ['foo.*', 'foo.', false];
        yield 'a9 an empty filter does not take an empty subject' => ['', '', false];
        yield 'a10 foo.> takes foo.*' => ['foo.>', 'foo.*', true];
        yield 'a11 * does not take >' => ['*', '>', false];
        yield 'a12 > takes >' => ['>', '>', true];
        yield 'a13 foo.bar.> does not take foo.*.baz' => ['foo.bar.>', 'foo.*.baz', false];
        yield 'a14 > takes foo' => ['>', 'foo', true];
        yield 'a15 foo.*bar does not take foo.xbar' => ['foo.*bar', 'foo.xbar', false];

        yield 'e1 > takes an empty subject' => ['>', '', true];
        yield 'e2 foo.> takes foo.' => ['foo.>', 'foo.', true];
        yield 'e3 foo.> takes foo..bar' => ['foo.>', 'foo..bar', true];

        yield 'k1 *.bar does not take foo.baz' => ['*.bar', 'foo.baz', false];
        yield 'k2 foo.*.baz takes foo.x.baz' => ['foo.*.baz', 'foo.x.baz', true];
    }

    #[DataProvider('filtersAndSubjects')]
    public function testMatchesAnswersAsTheServer(string $filter, string $subject, bool $expected): void
    {
        self::assertSame($expected, Subject::matches($filter, $subject));
    }

    /**
     * Each reason {@see Subject::problem()} gives for a subject that could not be subscribed as a `SUB`, and
     * `null` for one that could, with and without wildcards allowed (#359).
     *
     * @return iterable<string, array{string, bool, ?string}>
     */
    public static function subjectsAndTheirProblem(): iterable
    {
        yield 'empty subject' => ['', false, 'Subject must not be empty'];
        yield 'whitespace' => ['a b', false, 'Subject must not contain whitespace'];
        yield 'empty token' => ['a..b', false, 'Subject must not contain empty tokens'];
        yield 'a wildcard token, wildcards not allowed' => ['a.*', false, 'Wildcards are not allowed in publish subjects'];
        yield 'a misplaced >, wildcards allowed' => ['a.>.b', true, 'Wildcard ">" must be the last token'];
        yield 'a wildcard inside a longer token' => ['a.*b', false, 'Wildcards must occupy an entire token'];
        yield 'a.b, wildcards not allowed' => ['a.b', false, null];
        yield 'a.b, wildcards allowed' => ['a.b', true, null];
        yield 'a.*, wildcards allowed' => ['a.*', true, null];
        yield 'a.>, wildcards allowed' => ['a.>', true, null];
    }

    #[DataProvider('subjectsAndTheirProblem')]
    public function testProblemAnswersEachReasonOrNull(string $subject, bool $allowWildcards, ?string $expected): void
    {
        self::assertSame($expected, Subject::problem($subject, $allowWildcards));
    }

    /**
     * A filter the server accepts and reports back, but which the client's own subject check refuses ("Wildcards
     * must occupy an entire token"), gets an answer instead of an exception.
     */
    public function testAFilterTheClientWouldRefuseIsMatchedAsALiteral(): void
    {
        self::assertTrue(Subject::matches('p298.v*', 'p298.v*'));
        self::assertFalse(Subject::matches('p298.v*', 'p298.v1'));
        self::assertTrue(Subject::matches('p298.*', 'p298.*bar'));
    }
}
