'use strict';

// D20: a concrete destination subject has no whitespace, control characters,
// wildcards, or empty tokens (leading dot, trailing dot, "..").
const INVALID = /[\s\p{Cc}*>]|^\.|\.$|\.\./u;

// Returns an Error with code INVALID_SUBJECT, or null when the subject is fine.
function checkSubject(subject) {
  if (typeof subject === 'string' && subject && !INVALID.test(subject)) {
    return null;
  }
  return Object.assign(
    new Error(
      `Invalid destination subject${typeof subject === 'string' ? `: ${JSON.stringify(subject)}` : ''}`
    ),
    { code: 'INVALID_SUBJECT' }
  );
}

module.exports = { checkSubject };
