<?php

declare(strict_types=1);

namespace IDCT\NATS\Core;

/**
 * Matches subjects against subject filters by the rules of the NATS server.
 */
final class Subject
{
    /**
     * Whether the filter `$filter` takes the subject `$subject`.
     *
     * `$subject` may be a filter itself: then the answer is whether `$filter` takes every subject that `$subject`
     * takes (`foo.>` takes `foo.*`; `foo.*` does not take `foo.>`). A literal subject is a filter without wildcards,
     * so one method answers both questions, as one function of the server does.
     *
     * The rules are those of nats-server's `isSubsetMatchTokenized()` at v2.14.10 (`server/sublist.go`, which
     * `SubjectMatchesFilter()` reaches through `subjectIsSubsetMatch()`), tokens split at `.`:
     *
     * - a `*` token takes exactly one token, and a `>` token one token or more;
     * - a `*` or `>` inside a longer token (`foo.*bar`) is a literal;
     * - a `*` or `>` of `$subject` is taken only by the same wildcard of `$filter` or by a `>` of it;
     * - an empty token on either side gives false, and an empty string is one empty token: `''` takes nothing and
     *   `foo.*` does not take `foo.`. The tokens of `$subject` that a `>` of `$filter` takes are not looked at, as in
     *   the server, so `>` takes `''` and `foo.>` takes `foo.`.
     *
     * It validates nothing and never throws: a filter the server accepts but this client's own subject check would
     * refuse, such as `foo.*bar`, gets the server's answer.
     */
    public static function matches(string $filter, string $subject): bool
    {
        $filterTokens = explode('.', $filter);
        $subjectTokens = explode('.', $subject);

        foreach ($filterTokens as $index => $filterToken) {
            if (!isset($subjectTokens[$index]) || $filterToken === '') {
                return false;
            }

            if ($filterToken === '>') {
                return true;
            }

            $subjectToken = $subjectTokens[$index];
            if ($filterToken === '*') {
                // The server's checks of the subject token, an empty one or a `>`; a `*` of the subject is taken.
                if ($subjectToken === '' || $subjectToken === '>') {
                    return false;
                }

                continue;
            }

            // A literal token of the filter takes only the same token: never an empty one or a wildcard.
            if ($filterToken !== $subjectToken) {
                return false;
            }
        }

        return count($filterTokens) === count($subjectTokens);
    }
}
