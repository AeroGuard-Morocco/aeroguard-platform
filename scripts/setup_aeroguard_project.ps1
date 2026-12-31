#requires -Version 5.1
<#
  AeroGuard Morocco -> GitHub Project #5
  Preview: .\setup_aeroguard_project.ps1
  Apply:   .\setup_aeroguard_project.ps1 -Apply
  Prereq: GitHub CLI (gh), authenticated with repo + project scopes.
  This script writes ONLY issues and project fields/items, never code or EC2.
#>
[CmdletBinding()]
param(
  [string] $Owner = 'AeroGuard-Morocco',
  [string] $RepoName = 'aeroguard-platform',
  [int] $ProjectNumber = 5,
  [string] $CsvPath = (Join-Path $PSScriptRoot 'aeroguard_backlog.csv'),
  [switch] $Apply
)
$ErrorActionPreference = 'Stop'
$repo = "$Owner/$RepoName"
if (-not (Test-Path -LiteralPath $CsvPath)) { throw "Backlog not found: $CsvPath" }
$tasks = @(Import-Csv -LiteralPath $CsvPath -Encoding UTF8)
if ($tasks.Count -eq 0) { throw 'Backlog is empty.' }
Write-Host "AeroGuard project: $Owner / #$ProjectNumber ; Repository: $repo"
Write-Host "Backlog: $($tasks.Count) tasks"
if (-not $Apply) {
  Write-Host 'PREVIEW ONLY: No GitHub changes will be made.' -ForegroundColor Yellow
  $tasks | Select-Object ID,Title,OwnerRole,Priority,Workstream,Sprint | Format-Table -AutoSize
  Write-Host 'Run again with -Apply to create/update GitHub issues and project items.'
  return
}
if (-not (Get-Command gh -ErrorAction SilentlyContinue)) {
  throw 'GitHub CLI not installed. See https://cli.github.com/'
}
function CallGh {
  param([string[]] $GhArgs)
  $prevEap = $ErrorActionPreference
  $ErrorActionPreference = 'Continue'
  $res = & gh @GhArgs 2>&1 | ForEach-Object { "$_" }
  $ErrorActionPreference = $prevEap
  if ($LASTEXITCODE -ne 0 -and (($res | Out-String) -notmatch "Name has already been taken|Content already exists in this project")) { throw "gh $($GhArgs -join ' ') failed: $($res | Out-String)" }
  return ($res | Out-String).Trim()
}
function CallGhJson {
  param([string[]] $GhArgs)
  $s = CallGh -GhArgs $GhArgs
  return ($s | ConvertFrom-Json)
}
CallGh -GhArgs @('auth','status') | Out-Null
$project = CallGhJson -GhArgs @('project','view',[string]$ProjectNumber,'--owner',$Owner,'--format','json')
Write-Host "Project available: $($project.title)" -ForegroundColor Green
$fieldsData = CallGhJson -GhArgs @('project','field-list',[string]$ProjectNumber,'--owner',$Owner,'--format','json','--limit','100')
$fieldNames = @{}
foreach ($field in @($fieldsData.fields)) { if ($null -ne $field) { $fieldNames[[string]$field.name] = $true } }
$fieldSpecs = @(
  @{Name='Priority';Options='P0,P1,P2'},
  @{Name='Workstream';Options='Ingestion,Streaming,Lakehouse,ML,Dashboard,DevOps,QA,Documentation,Security'},
  @{Name='Owner Role';Options='M1,M2,M3,Equipe'},
  @{Name='Sprint';Options='S1,S2,S3,S4'}
)
foreach ($spec in $fieldSpecs) {
  if ($fieldNames.ContainsKey($spec.Name)) {
    Write-Host "Using existing field: $($spec.Name)"
  } else {
    CallGh -GhArgs @('project','field-create',[string]$ProjectNumber,'--owner',$Owner,'--name',$spec.Name,'--data-type','SINGLE_SELECT','--single-select-options',$spec.Options) | Out-Null
    Write-Host "Created field: $($spec.Name)" -ForegroundColor Green
  }
}
# Linking is not essential to item-add; it makes the project visible on the repo.
try { CallGh -GhArgs @('project','link',[string]$ProjectNumber,'--owner',$Owner,'--repo',$repo) | Out-Null }
catch { Write-Warning "Repository link may already exist: $_" }
$existingIssues = @(CallGhJson -GhArgs @('issue','list','--repo',$repo,'--state','all','--limit','1000','--json','title,url'))
$issuesByTitle = @{}
foreach ($issue in $existingIssues) { if ($null -ne $issue -and $issue.title) { $issuesByTitle[[string]$issue.title] = [string]$issue.url } }
$projectItems = CallGhJson -GhArgs @('project','item-list',[string]$ProjectNumber,'--owner',$Owner,'--format','json','--limit','500')
$addedUrls = @{}
foreach ($item in @($projectItems.items)) {
  if ($null -ne $item -and $null -ne $item.content -and $item.content.url) { $addedUrls[[string]$item.content.url] = $true }
}
$created=0; $added=0; $skipped=0
foreach ($t in $tasks) {
  $title = "[$($t.ID)] $($t.Title)"
  if ($issuesByTitle.ContainsKey($title)) {
    $url = $issuesByTitle[$title]
    Write-Host "Existing issue: $title"
  } else {
    $checklist = (@($t.Acceptance -split '\|') | ForEach-Object { "- [ ] $($_.Trim())" }) -join "`n"
    $body = @"
## Objectif
$($t.Description)

## Criteres d'acceptation
$checklist

## Pilotage
- Role responsable : $($t.OwnerRole) (assigner ensuite le vrai compte GitHub)
- Priorite : $($t.Priority)
- Domaine : $($t.Workstream)
- Sprint suggere : $($t.Sprint)

## Preuves attendues
Joindre liens des PR, logs/tests, commit SHA et captures utiles. Aucun resultat non verifie.
"@
    $url = CallGh -GhArgs @('issue','create','--repo',$repo,'--title',$title,'--body',$body)
    $url = (($url -split "`n") | Select-Object -Last 1).Trim()
    if ($url -notmatch '^https://github\.com/') { throw "Unable to read issue URL for ${title}: $url" }
    $issuesByTitle[$title] = $url
    $created++
    Write-Host "Created issue: $title" -ForegroundColor Green
  }
  if ($addedUrls.ContainsKey($url)) { $skipped++; Write-Host "Already on board: $title"; continue }
  CallGh -GhArgs @('project','item-add',[string]$ProjectNumber,'--owner',$Owner,'--url',$url) | Out-Null
  $addedUrls[$url] = $true
  $added++
  foreach ($pair in @(
    @{Field='Priority';Value=$t.Priority},
    @{Field='Workstream';Value=$t.Workstream},
    @{Field='Owner Role';Value=$t.OwnerRole},
    @{Field='Sprint';Value=$t.Sprint}
  )) {
    try {
      CallGh -GhArgs @('project','item-edit',[string]$ProjectNumber,'--owner',$Owner,'--url',$url,'--field',$pair.Field,'--value',[string]$pair.Value) | Out-Null
    } catch {
      Write-Warning "Set '$($pair.Field)' on $title manually if field options differ: $_"
    }
  }
  Write-Host "Added to Project #${ProjectNumber}: $title" -ForegroundColor Green
}
Write-Host "DONE. Issues created: $created; board items added: $added; items already on board: $skipped" -ForegroundColor Green
Write-Host "Open: https://github.com/orgs/$Owner/projects/$ProjectNumber"
Write-Host 'Configure Board/Table/Roadmap views in the GitHub web UI. Assign actual GitHub users manually.'
