# Security

fasT talks to strangers on the internet all day, so it treats everything a
peer, tracker or torrent sends as hostile. The guide's
[Security section](https://fast.codeminute.dev/guide.html#security) lists what
it guards against.

## Reporting a problem

If you find a security problem in fasT, please report it privately through
GitHub: open the repository's **Security** tab and choose **Report a
vulnerability**. Please don't open a public issue for it. You'll get an answer
as soon as possible, and credit in the release notes if you'd like it.

## Checking a download

Every download on the [releases page](https://github.com/codeminute-the-dev/fast/releases)
is built by GitHub Actions from this repository's source, and comes with a
signed record of the commit and workflow that built it. To check one:

```
gh attestation verify fasT-0.1.1-windows-x64.zip --repo codeminute-the-dev/fast
```

More ways to check, including SHA-256 sums: https://fast.codeminute.dev/verify.html
