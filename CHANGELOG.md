# Changelog

## [v0.7.0](https://github.com/mashiike/setddblock/compare/v0.6.2...v0.7.0) - 2026-12-02

- ci: build releases with go.mod's Go version and drop Go 1.23 from tests by @mashiike in https://github.com/mashiike/setddblock/pull/202
- Bump Songmu/tagpr from 1.10.0 to 1.18.1 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/197
- Bump actions/setup-go from 6.1.0 to 6.4.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/199
- Bump reviewdog/action-golangci-lint from 2.8.0 to 2.10.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/200
- Bump goreleaser/goreleaser-action from 6.4.0 to 7.0.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/201
- Bump the aws-sdk-go-v2 group with 3 updates by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/196
- Bump actions/checkout from 6.0.1 to 6.0.2 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/198
- Fix heartbeat panic and argument rewriting; stop the command when the lock is lost by @mashiike in https://github.com/mashiike/setddblock/pull/204
- Follow setlock for exit status, -x and signals by @mashiike in https://github.com/mashiike/setddblock/pull/205
- chore: add AGENTS.md and Taskfile for AI-assisted development by @mashiike in https://github.com/mashiike/setddblock/pull/206
- chore(deps): bump Songmu/tagpr from 1.18.1 to 1.22.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/208
- chore(deps): bump goreleaser/goreleaser-action from 7.0.0 to 7.3.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/209
- chore(deps): bump the aws-sdk-go-v2 group with 3 updates by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/210
- chore(deps): bump github.com/stretchr/testify from 1.11.1 to 1.12.1 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/211
- chore(deps): bump actions/checkout from 6.0.2 to 7.0.1 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/207

## [v0.6.2](https://github.com/mashiike/setddblock/compare/v0.6.1...v0.6.2) - 2026-04-05
- Bump Songmu/tagpr from 1.9.0 to 1.10.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/192
- Bump actions/checkout from 5.0.0 to 6.0.1 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/191
- Bump the aws-sdk-go-v2 group with 3 updates by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/184
- Bump reviewdog/action-misspell from 1.26.3 to 1.27.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/185
- Bump reviewdog/action-actionlint from 1.68.0 to 1.69.1 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/190
- Bump actions/setup-go from 6.0.0 to 6.1.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/188

## [v0.6.1](https://github.com/mashiike/setddblock/compare/v0.6.0...v0.6.1) - 2026-04-04
- Fix typo in WithDelay function comment by @shogo82148 in https://github.com/mashiike/setddblock/pull/193

## [v0.6.0](https://github.com/mashiike/setddblock/compare/v0.5.0...v0.6.0) - 2025-10-17
- Update README.md - add DeleteItem by @keen99 in https://github.com/mashiike/setddblock/pull/165
- Bump github.com/aws/aws-sdk-go-v2/config from 1.27.4 to 1.27.16 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/163
- CI/CD Mentenance by @mashiike in https://github.com/mashiike/setddblock/pull/170
- upgrade Dependabot config by @mashiike in https://github.com/mashiike/setddblock/pull/172
- Bump Songmu/tagpr from 1.8.4 to 1.9.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/179
- Bump actions/setup-go from 1.1.3 to 6.0.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/175
- no use staticcheck and update reviewdog by @mashiike in https://github.com/mashiike/setddblock/pull/180
- dynamodb-local update by @mashiike in https://github.com/mashiike/setddblock/pull/171
- Bump github.com/stretchr/testify from 1.8.4 to 1.11.1 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/176
- Bump actions/checkout from 2.7.0 to 5.0.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/177
- Bump goreleaser/goreleaser-action from 5.1.0 to 6.4.0 by @dependabot[bot] in https://github.com/mashiike/setddblock/pull/174
- use log/slog by @mashiike in https://github.com/mashiike/setddblock/pull/181
- EndpointResolver is deprecated by @mashiike in https://github.com/mashiike/setddblock/pull/182
- feat: force-acquire after TTL when ExpireGracePeriod is set by @mashiike in https://github.com/mashiike/setddblock/pull/183

## [v0.5.0](https://github.com/mashiike/setddblock/compare/v0.4.0...v0.5.0) - 2024-02-27
- README.md is lye. short flags -nX can not use. fix this by @mashiike in https://github.com/mashiike/setddblock/pull/138
- Bump gopkg.in/yaml.v3 from 3.0.0-20200313102051-9f266ea9e77c to 3.0.0 by @dependabot in https://github.com/mashiike/setddblock/pull/101
- Bump github.com/fujiwara/logutils from 1.1.0 to 1.1.2 by @dependabot in https://github.com/mashiike/setddblock/pull/76
- Bump golang.org/x/sys from 0.0.0-20210630005230-0f9fa26af87c to 0.1.0 by @dependabot in https://github.com/mashiike/setddblock/pull/74
- Bump github.com/fatih/color from 1.13.0 to 1.16.0 by @dependabot in https://github.com/mashiike/setddblock/pull/120

## [v0.4.0](https://github.com/mashiike/setddblock/compare/v0.3.2...v0.4.0) - 2024-02-27
- Bump github.com/aws/aws-sdk-go-v2 from 1.11.0 to 1.17.6 by @dependabot in https://github.com/mashiike/setddblock/pull/82
- Bump github.com/aws/aws-sdk-go-v2/config from 1.10.0 to 1.18.39 by @dependabot in https://github.com/mashiike/setddblock/pull/103
- add tagpr and reviewdog by @mashiike in https://github.com/mashiike/setddblock/pull/134
- allow `--` separate by @mashiike in https://github.com/mashiike/setddblock/pull/137
- update go modules, and support go 1.19 ~  by @mashiike in https://github.com/mashiike/setddblock/pull/136

## [v0.3.2](https://github.com/mashiike/setddblock/compare/v0.3.1...v0.3.2) - 2021-11-09
- Feature/v0.3.2 by @mashiike in https://github.com/mashiike/setddblock/pull/7

## [v0.3.1](https://github.com/mashiike/setddblock/compare/v0.3.0...v0.3.1) - 2021-11-09
- need wait for update ttl after create table by @mashiike in https://github.com/mashiike/setddblock/pull/6

## [v0.3.0](https://github.com/mashiike/setddblock/compare/v0.1.0...v0.3.0) - 2021-11-09
- Feature/fix typo by @mashiike in https://github.com/mashiike/setddblock/pull/1
- Feature/modify interface by @mashiike in https://github.com/mashiike/setddblock/pull/2
- implement timeout flag by @mashiike in https://github.com/mashiike/setddblock/pull/3
- fix #3 use exec context by @mashiike in https://github.com/mashiike/setddblock/pull/4
- github actions ci trigger rule change by @mashiike in https://github.com/mashiike/setddblock/pull/5

## [v0.1.0](https://github.com/mashiike/setddblock/compare/v0.0.0...v0.1.0) - 2021-11-08

## [v0.0.0](https://github.com/mashiike/setddblock/commits/v0.0.0) - 2021-11-08
