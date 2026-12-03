"""
8A-2B-12A: seznam běžných hesel pro password policy (app/core/password_policy.py).

Policy vyžaduje aspoň 12 znaků, takže krátká hesla ze známých žebříčků odpadnou sama. Tady jsou (a) běžná hesla,
která 12 znaků MAJÍ, a (b) ZÁKLADY, ze kterých lidé dlouhé heslo skládají (základ + číslice / rok / vykřičník).
Porovnává se bez ohledu na velikost písmen a po náhradě obvyklých záměn (0→o, 1→l, 3→e, 4→a, 5→s, @→a, $→s).
"""

# Běžná hesla s délkou >= 12 (mezinárodní žebříčky + česká a slovenská specifika).
COMMON_PASSWORDS = frozenset({
    "123456789012", "1234567890123", "12345678901234", "123456789abc", "1234567890ab", "1234567890qw", "123123123123",
    "121212121212", "111111111111", "000000000000", "112233445566", "123456123456", "987654321098", "0123456789ab",
    "qwertyuiop12", "qwertyuiop123", "qwertyuiopas", "qwertzuiop12", "qwertzuiop123", "qwertzuiopas", "asdfghjkl123",
    "1q2w3e4r5t6y", "1qaz2wsx3edc", "q1w2e3r4t5y6", "zaq12wsxcde3", "qazwsxedcrfv", "qweasdzxc123", "1qazxsw23edc",
    "passwordpassword", "password1234", "password12345", "password123456", "passw0rd1234", "mypassword123",
    "administrator", "administrator1", "admin1234567", "adminadmin12", "adminadminadmin", "letmein12345",
    "welcome12345", "welcome123456", "iloveyou1234", "iloveyou12345", "sunshine1234", "princess1234", "football1234",
    "baseball1234", "superman1234", "trustno11234", "changeme1234", "changemenow1", "default12345", "testtest1234",
    "heslo1234567", "heslo12345678", "heslo123456789", "hesloheslo12", "hesloheslo123", "nbusr123nbusr", "mojeheslo123",
    "tajneheslo123", "tajneheslo12", "noveheslo123", "noveheslo1234", "jahoda123456", "martin123456", "milujuteb123",
    "milujemta123", "slunicko1234", "sluniecko123", "lokomotiva12", "zmrzlina1234", "ahojahojahoj",
})

# Základy: heslo tvořené JEN základem (i opakovaným) a číslicemi / znaménky kolem je běžné, i když je dlouhé.
COMMON_BASES = frozenset({
    "password", "passwd", "heslo", "tajneheslo", "mojeheslo", "noveheslo", "admin", "administrator", "root", "user",
    "login", "welcome", "letmein", "changeme", "default", "secret", "qwerty", "qwertz", "qwertyuiop", "qwertzuiop",
    "asdfgh", "asdfghjkl", "zxcvbn", "zxcvbnm", "iloveyou", "monkey", "dragon", "master", "sunshine", "princess",
    "football", "baseball", "superman", "batman", "test", "testing", "demo", "guest", "esl", "eslmanagement", "demo",
    "demo", "cenovka", "cenovky", "prodejna", "slunicko", "jahoda", "ahoj", "milujute", "abc", "abcd", "abcdef",
})
