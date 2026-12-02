param(
 [Parameter(Mandatory=$true)][string]$InputJson,
 [Parameter(Mandatory=$true)][string]$OutputDirectory,
 [string]$Server='(localdb)\MeridianAssessment',
 [string]$Database=('MeridianAssessment_'+(Get-Date -Format 'yyyyMMdd_HHmmss'))
)
$ErrorActionPreference='Stop'
Set-StrictMode -Version Latest
Add-Type -AssemblyName System.Data
if($Database -notmatch '^MeridianAssessment_[A-Za-z0-9_]+$'){throw 'Only isolated assessment database names are allowed'}
$repoRoot=Split-Path $PSScriptRoot -Parent
$inputData=Get-Content -LiteralPath $InputJson -Raw | ConvertFrom-Json
New-Item -ItemType Directory -Force -Path $OutputDirectory | Out-Null
$outputRoot=(Resolve-Path $OutputDirectory).Path
$builder=New-Object System.Data.SqlClient.SqlConnectionStringBuilder
$builder['Data Source']=$Server
$builder['Integrated Security']=$true
$builder['Connect Timeout']=30
$builder['Application Name']='Meridian isolated warehouse assessment'
$master=[System.Data.SqlClient.SqlConnection]::new($builder.get_ConnectionString())
$master.Open()
try{
 $cmd=$master.CreateCommand()
 $cmd.CommandText='SELECT COUNT(*) FROM sys.databases WHERE name=@name'
 [void]$cmd.Parameters.AddWithValue('@name',$Database)
 if([int]$cmd.ExecuteScalar() -ne 0){throw 'Refusing to overwrite an existing database'}
 $mdf=(Join-Path $outputRoot ($Database+'.mdf')).Replace("'","''")
 $ldf=(Join-Path $outputRoot ($Database+'.ldf')).Replace("'","''")
 $cmd.Parameters.Clear()
 $cmd.CommandText="CREATE DATABASE [$Database] ON PRIMARY (NAME=N'$Database',FILENAME=N'$mdf') LOG ON (NAME=N'${Database}_log',FILENAME=N'$ldf')"
 [void]$cmd.ExecuteNonQuery()
}finally{$master.Dispose()}
$builder['Initial Catalog']=$Database
$conn=[System.Data.SqlClient.SqlConnection]::new($builder.get_ConnectionString())
$conn.Open()
function Invoke-Sql([string]$Text,$Transaction=$null,$Controls=$null){
 $command=$conn.CreateCommand();$command.CommandTimeout=180;$command.CommandText=$Text
 if($null -ne $Transaction){$command.Transaction=$Transaction}
 if($null -ne $Controls){
  [void]$command.Parameters.Add('@expected_claims',[System.Data.SqlDbType]::BigInt);$command.Parameters['@expected_claims'].Value=[long]$Controls.claims
  [void]$command.Parameters.Add('@expected_incurred',[System.Data.SqlDbType]::BigInt);$command.Parameters['@expected_incurred'].Value=[long]$Controls.incurred_cents
  [void]$command.Parameters.Add('@expected_paid',[System.Data.SqlDbType]::BigInt);$command.Parameters['@expected_paid'].Value=[long]$Controls.net_paid_cents
 }
 try{[void]$command.ExecuteNonQuery()}finally{$command.Dispose()}
}
function Read-Sql([string]$Text){
 $cmd=$conn.CreateCommand();$cmd.CommandText=$Text;$adapter=New-Object System.Data.SqlClient.SqlDataAdapter $cmd
 $table=New-Object System.Data.DataTable
 try{[void]$adapter.Fill($table);return ,$table}finally{$adapter.Dispose();$cmd.Dispose()}
}
try{
 foreach($batch in ((Get-Content "$PSScriptRoot/schema.sql" -Raw) -split '(?im)^GO\s*$')){if($batch.Trim()){Invoke-Sql $batch}}
 $table=New-Object System.Data.DataTable
 foreach($column in @('raw_id','source','original_payload','effective_payload','accepted','rejection_reason','digest')){
  $type=if($column -eq 'raw_id'){[long]}elseif($column -eq 'accepted'){[bool]}else{[string]}
  [void]$table.Columns.Add($column,$type)
 }
 foreach($r in $inputData.bronze){
  $row=$table.NewRow()
  foreach($column in $table.Columns){$value=$r.($column.ColumnName);$row[$column.ColumnName]=if($null -eq $value){[DBNull]::Value}else{$value}}
  $table.Rows.Add($row)
 }
 $transaction=$conn.BeginTransaction()
 try{
  $bulk=New-Object System.Data.SqlClient.SqlBulkCopy($conn,[System.Data.SqlClient.SqlBulkCopyOptions]::CheckConstraints,$transaction)
  $bulk.DestinationTableName='raw.bronze'
  foreach($column in $table.Columns){[void]$bulk.ColumnMappings.Add($column.ColumnName,$column.ColumnName)}
  try{$bulk.WriteToServer($table)}finally{$bulk.Dispose()}
  Invoke-Sql (Get-Content "$PSScriptRoot/transform.sql" -Raw) $transaction $inputData.controls
  $transaction.Commit()
 }catch{$transaction.Rollback();throw}finally{$transaction.Dispose()}
 Invoke-Sql (Get-Content "$PSScriptRoot/security.sql" -Raw)
 $access=@()
 foreach($case in @(
  @{name='reader_select_analytics';sql='SELECT TOP(1) claim_id FROM analytics.fact_claim';denied=$false},
  @{name='reader_denied_raw';sql='SELECT TOP(1) raw_id FROM raw.bronze';denied=$true},
  @{name='reader_denied_reporting_write';sql='UPDATE analytics.fact_claim SET incurred_cents=incurred_cents WHERE 1=0';denied=$true}
 )){
  Invoke-Sql "EXECUTE AS USER='assessment_reader'"
  $denied=$false
  try{Invoke-Sql $case.sql}catch{if($_.Exception.InnerException.Number -ne 229){throw};$denied=$true}finally{Invoke-Sql 'REVERT'}
  if($denied -ne $case.denied){throw ('Access control mismatch: '+$case.name)}
  $access+=@{name=$case.name;expected_denied=$case.denied;observed_denied=$denied;passed=$true}
 }
 # Wrong independent amount must abort and restore the prior published tables.
 $negative=$inputData.controls.PSObject.Copy();$negative.incurred_cents=[long]$negative.incurred_cents+1
 $detected=$false
 try{Invoke-Sql (Get-Content "$PSScriptRoot/transform.sql" -Raw) $null $negative}catch{
  if($_.Exception.InnerException.Number -ne 51007){throw};$detected=$true
  if($conn.State -eq 'Open'){Invoke-Sql 'IF @@TRANCOUNT>0 ROLLBACK'}
 }
 if(-not $detected){throw 'One-cent mismatch was not detected'}
 $totals=Read-Sql 'SELECT COUNT_BIG(*) claims,SUM(incurred_cents) incurred_cents,SUM(net_paid_cents) net_paid_cents,SUM(outstanding_cents) outstanding_cents FROM analytics.mart_claim_balance'
 if([long]$totals.Rows[0].incurred_cents -ne [long]$inputData.controls.incurred_cents){throw 'Failed build altered published values'}
 foreach($name in @('dim_customer','dim_policy','dim_date','dim_claim','fact_claim','fact_payment','mart_claim_balance')){
  $rows=Read-Sql "SELECT * FROM analytics.$name"
  $records=@(foreach($row in $rows.Rows){
   $record=[ordered]@{}
   foreach($column in $rows.Columns){
    $value=$row[$column.ColumnName]
    if($value -is [DBNull]){$value=$null}
    elseif($value -is [DateTime]){$value=$value.ToString('yyyy-MM-dd',[Globalization.CultureInfo]::InvariantCulture)}
    $record[$column.ColumnName]=$value
   }
   [pscustomobject]$record
  })
  $records | Export-Csv -LiteralPath (Join-Path $outputRoot ($name+'.csv')) -NoTypeInformation -Encoding UTF8
  $records | ForEach-Object { $_ | ConvertTo-Json -Depth 6 -Compress } | Set-Content -LiteralPath (Join-Path $outputRoot ($name+'.ndjson')) -Encoding UTF8
 }
 # SHOWPLAN must be switched off before reading real engine metadata.
 Invoke-Sql 'SET SHOWPLAN_XML ON'
 try{
  $plan=Read-Sql "SELECT claim_id,incurred_cents FROM analytics.fact_claim WHERE claim_key=LOWER(CONVERT(varchar(32),HASHBYTES('MD5','CLM-00001'),2))"
  [string]$plan.Rows[0][0] | Set-Content -LiteralPath (Join-Path $outputRoot 'query-plan.xml') -Encoding UTF8
 }finally{Invoke-Sql 'SET SHOWPLAN_XML OFF'}
 $engine=Read-Sql "SELECT CONVERT(varchar(128),SERVERPROPERTY('ProductVersion')) version,CONVERT(varchar(128),SERVERPROPERTY('Edition')) edition"
 $result=@{status='passed';scope='Actual isolated SQL Server execution; database users are not Entra identities';server=$Server;database=$Database;engine=@{version=$engine.Rows[0].version;edition=$engine.Rows[0].edition};one_cent_failure_detected=$detected;rollback_preserved_publication=$true;query_plan=@{kind='estimated';file='query-plan.xml'};access_checks=$access;utc=[DateTime]::UtcNow.ToString('o')}
 $result | ConvertTo-Json -Depth 10 | Set-Content -LiteralPath (Join-Path $outputRoot 'execution.json') -Encoding UTF8
 Write-Output ('SQL Server assessment passed: '+$Database)
}finally{$conn.Dispose()}
