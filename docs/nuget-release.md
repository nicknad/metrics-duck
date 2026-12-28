# Publishing MetricsDuck to NuGet

Step-by-step release guide for the `MetricsDuck` package (`src/MetricsDuck/MetricsDuck.csproj`).
Commands are PowerShell (Windows); for bash, set environment variables with `export`.

Official references:

- [dotnet pack](https://learn.microsoft.com/en-us/dotnet/core/tools/dotnet-pack)
- [dotnet nuget push](https://learn.microsoft.com/en-us/dotnet/core/tools/dotnet-nuget-push)
- [NuGet symbol packages (.snupkg)](https://learn.microsoft.com/en-us/nuget/create-packages/symbol-packages-snupkg)
- [NuGet Trusted Publishing](https://learn.microsoft.com/en-us/nuget/nuget-org/trusted-publishing)
- [How to publish NuGet packages](https://learn.microsoft.com/en-us/nuget/nuget-org/publish-a-package)

## 0. Current release facts

- Package ID: `MetricsDuck`
- Current version: `0.1.0` (`<Version>` in `src/MetricsDuck/MetricsDuck.csproj`)
- TFMs: `net10.0;net11.0`
- License: MIT (`<PackageLicenseExpression>MIT</PackageLicenseExpression>`)
- Packed files: `README.md`, `LICENSE`, `lib/net10.0/MetricsDuck.{dll,xml}`, `lib/net11.0/MetricsDuck.{dll,xml}`
- Symbols: `artifacts/MetricsDuck.0.1.0.snupkg` (Portable PDBs, SourceLink)
- Needs .NET SDK 10.0.x and 11.0.x on the machine (matching CI) and the `net10.0` + `net11.0` runtimes to run both test passes.

Known issue at the time of writing: CI is red on timing-sensitive test assertions (`ConcurrencyTests.cs:92`, `MaintenanceCoordinationTests.cs:35` and `:110`). The package itself builds and works; apply the proposed test fixes from the CI investigation and get green CI before uploading.

## 1. Finalize version and API baseline

Before packing:

1. Set `<Version>` and `<PackageReleaseNotes>` in `src/MetricsDuck/MetricsDuck.csproj` if this is not the initial `0.1.0`.
2. For any public API change, move the entries from `src/MetricsDuck/PublicAPI.Unshipped.txt` into `src/MetricsDuck/PublicAPI.Shipped.txt` so the shipped baseline matches the release.
3. Commit everything and make sure the working tree is clean. `dotnet pack` embeds the current commit in the `.nuspec` repository metadata, so pack only after committing.

```powershell
git status --short
git rev-parse --short HEAD
```

Expected: `git status --short` prints nothing. If you bump the version, use a new version; NuGet.org versions are immutable and cannot be reused.

## 2. Restore, build, and test

From the repository root:

```powershell
$env:CI = "true"

dotnet restore MetricsDuck.slnx
dotnet build MetricsDuck.slnx --configuration Release --no-restore

dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj --configuration Release --no-build --framework net10.0
dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj --configuration Release --no-build --framework net11.0

Remove-Item Env:CI
```

Both test runs must end with `Passed! - Failed: 0, Passed: 72, Skipped: 0, Total: 72` (or the current expected count after adding tests). `$env:CI=true` sets `ContinuousIntegrationBuild=true` for deterministic paths/SourceLink.

## 3. Pack

```powershell
Remove-Item -Recurse -Force artifacts -ErrorAction SilentlyContinue

$env:CI = "true"
dotnet pack src/MetricsDuck/MetricsDuck.csproj --configuration Release --no-build --output artifacts
Remove-Item Env:CI
```

Expected output in `artifacts/`:

- `MetricsDuck.0.1.0.nupkg`
- `MetricsDuck.0.1.0.snupkg`

## 4. Inspect the package before uploading

```powershell
$preview = Join-Path $env:TEMP "metricsduck-nupkg-preview"
Remove-Item -Recurse -Force $preview -ErrorAction SilentlyContinue
Expand-Archive "artifacts/MetricsDuck.0.1.0.nupkg" -DestinationPath $preview
Get-ChildItem -Recurse -File $preview | ForEach-Object { $_.FullName.Substring($preview.Length + 1) }
Get-Content "$preview/MetricsDuck.nuspec"
```

Check:

- File list is only `LICENSE`, `README.md`, `MetricsDuck.nuspec`, and `lib/net10.0` / `lib/net11.0` `MetricsDuck.dll` + `MetricsDuck.xml` (plus NuGet's package metadata files).
- Nuspec has `id=exact package ID`, `version`, `authors`, `license`, `readme`, `projectUrl`, `copyright`, `releaseNotes`, `repository` with the real commit, and dependency groups for both `net10.0` and `net11.0`.
- No sample files, `wwwroot`, vendor JS, tests, or PDBs in the main `.nupkg`.
- Packed `README.md` contains the `dotnet add package MetricsDuck` installation section.

## 5. Optional clean-consumer smoke test

Restore/build the packed package in a fresh temp project that has no reference to the repo:

```powershell
$root = Join-Path $env:TEMP "metricsduck-smoke"
Remove-Item -Recurse -Force $root -ErrorAction SilentlyContinue
New-Item -ItemType Directory "$root\feed", "$root\consumer" | Out-Null
Copy-Item "artifacts/MetricsDuck.0.1.0.nupkg" "$root\feed"

@"
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="local" value="$root\feed" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
</configuration>
"@ | Set-Content "$root\NuGet.Config"

@'
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFrameworks>net10.0;net11.0</TargetFrameworks>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="MetricsDuck" Version="0.1.0" />
  </ItemGroup>
</Project>
'@ | Set-Content "$root\consumer\consumer.csproj"

@'
using MetricsDuck;

var dir = Path.Combine(Path.GetTempPath(), "metricsduck-smoke-" + Guid.NewGuid().ToString("N"));
using var exporter = new DuckDbMetricExporter(new DuckDbMetricExporterOptions
{
    DataDirectory = dir,
    EnableBackgroundMaintenance = false,
});
var status = exporter.GetStatus();
Console.WriteLine($"StagedRows={status.StagedRows} IsFaulted={status.IsFaulted} IsFinalized={status.IsFinalized}");
'@ | Set-Content "$root\consumer\Program.cs"

dotnet restore "$root\consumer\consumer.csproj" --configfile "$root\NuGet.Config" --packages "$root\packages"
dotnet build "$root\consumer\consumer.csproj" --configuration Release --no-restore
dotnet run --project "$root\consumer\consumer.csproj" --configuration Release --no-build --framework net10.0
dotnet run --project "$root\consumer\consumer.csproj" --configuration Release --no-build --framework net11.0
```

Expected: restore/build exit 0 and the run prints `IsFaulted=False` for both TFMs.
Clean up `$root` afterwards if desired.

## 6. Upload to NuGet.org

### Option A — API key from your machine

Create a NuGet.org API key with **Push new packages and package versions** scope for package glob `MetricsDuck` (first publish claims the `MetricsDuck` package ID). Keep it out of shell history and never commit it.

```powershell
$env:NUGET_API_KEY = "<your-nuget-api-key>"

dotnet nuget push artifacts/MetricsDuck.0.1.0.nupkg `
  --source https://api.nuget.org/v3/index.json `
  --skip-duplicate

Remove-Item Env:NUGET_API_KEY
```

Notes:

- Push only the `.nupkg`. `dotnet nuget push` automatically pushes the adjacent `MetricsDuck.0.1.0.snupkg` from the same folder; do **not** also pass the `.snupkg` or a `*` glob, or it may be pushed twice.
- `--skip-duplicate` treats an existing package/version (409) as a warning instead of a failed push.
- Publishing is immediate; wait for NuGet.org validation/indexing (usually minutes) before announcing.

### Option B — Trusted Publishing from GitHub Actions (recommended)

No long-lived API key:

1. On NuGet.org, open **Account → Trusted Publishing** and add a policy for repository owner `nicknad`, repository `metrics-duck`, and your release workflow filename (for example `release.yml`).
2. In the workflow, grant `permissions: id-token: write`, request a short-lived key with `NuGet/login@v1` (for example step id `login`, input `user` set to your NuGet profile name), and pass `${{ steps.login.outputs.NUGET_API_KEY }}` to:

```yaml
- name: Push package
  run: >
    dotnet nuget push artifacts/MetricsDuck.0.1.0.nupkg
    --source https://api.nuget.org/v3/index.json
    --api-key ${{ steps.login.outputs.NUGET_API_KEY }}
    --skip-duplicate
```

The temporary key is valid for one hour; request it in the same job shortly before pushing.

## 7. Verify the published package

After NuGet.org finishes indexing (allow a few minutes):

```powershell
dotnet package search MetricsDuck --exact-match --source https://api.nuget.org/v3/index.json

$consumer = Join-Path $env:TEMP "MetricsDuck.PublishedConsumer"
Remove-Item -Recurse -Force $consumer -ErrorAction SilentlyContinue
dotnet new console -n MetricsDuck.PublishedConsumer -o $consumer
dotnet add "$consumer\MetricsDuck.PublishedConsumer.csproj" package MetricsDuck --version 0.1.0
dotnet build "$consumer\MetricsDuck.PublishedConsumer.csproj" --configuration Release
```

Confirm:

- Package page/README renders the installation section and links correctly.
- `MetricsDuck` version `0.1.0` resolves from nuget.org in a fresh package cache.
- Symbols are listed on the package page (`Symbols` / source-link availability) after symbol validation.

## Quick copy-paste summary

```powershell
# from clean committed repo root
$env:CI = "true"
dotnet restore MetricsDuck.slnx
dotnet build MetricsDuck.slnx -c Release --no-restore
dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj -c Release --no-build --framework net10.0
dotnet test tests/MetricsDuck.Tests/MetricsDuck.Tests.csproj -c Release --no-build --framework net11.0
Remove-Item -Recurse -Force artifacts -ErrorAction SilentlyContinue
dotnet pack src/MetricsDuck/MetricsDuck.csproj -c Release --no-build -o artifacts
Remove-Item Env:CI

# after inspecting artifacts/MetricsDuck.0.1.0.nupkg (and .snupkg sibling)
$env:NUGET_API_KEY = "<your-nuget-api-key>"
dotnet nuget push artifacts/MetricsDuck.0.1.0.nupkg -s https://api.nuget.org/v3/index.json --skip-duplicate
Remove-Item Env:NUGET_API_KEY
```
