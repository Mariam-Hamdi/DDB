param(
    [string]$MySQLHost = "127.0.0.1",
    [int]$MySQLPort = 3306,
    [string]$MySQLUser = "root",
    [string]$MySQLPassword = "",
    [switch]$Rebuild
)

$projectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $projectRoot

if ($Rebuild) {
    go build -o gateway.exe ./cmd/gateway
    go build -o master.exe ./cmd/master
    go build -o reducer.exe ./cmd/reducer
    go build -o slave.exe ./cmd/slave
}

$clusterPeers = "master-1|http://127.0.0.1:8001|master|1;reducer-1|http://127.0.0.1:8002|reducer|2;worker-1|http://127.0.0.1:8003|worker|3;worker-2|http://127.0.0.1:8004|worker|4;worker-3|http://127.0.0.1:8005|worker|5;worker-4|http://127.0.0.1:8006|worker|6"
$bonusWorkers = "python-worker|http://127.0.0.1:8091|python;node-worker|http://127.0.0.1:8092|node"
$replicationSecret = "distdb-secret"
$mysqlDsn = "{0}:{1}@tcp({2}:{3})/mysql?parseTime=true&multiStatements=true" -f $MySQLUser, $MySQLPassword, $MySQLHost, $MySQLPort

function Start-DistDbProcess {
    param(
        [string]$Title,
        [string]$Command
    )

    Start-Process powershell -ArgumentList @(
        "-NoExit",
        "-Command",
        $Command
    ) -WorkingDirectory $projectRoot | Out-Null

    Write-Host "started $Title"
}

function New-ServiceCommand {
    param(
        [string]$NodeID,
        [string]$Role,
        [int]$Port,
        [string]$ExeName,
        [switch]$WithDB,
        [switch]$WithBonusWorkers,
        [switch]$WithTLS
    )

    $parts = @(
        "`$env:NODE_ID='$NodeID'",
        "`$env:NODE_ROLE='$Role'",
        "`$env:PORT='$Port'",
        "`$env:REPLICATION_SECRET='$replicationSecret'",
        "`$env:CLUSTER_PEERS='$clusterPeers'"
    )

    if ($WithDB) {
        $parts += "`$env:MYSQL_DSN='$mysqlDsn'"
    }
    if ($WithBonusWorkers) {
        $parts += "`$env:BONUS_WORKERS='$bonusWorkers'"
    }
    if ($WithTLS) {
        $parts += "`$env:TLS_ENABLED='true'"
    }

    $parts += "& '.\$ExeName'"
    return ($parts -join "; ")
}

Start-DistDbProcess "gateway" (New-ServiceCommand -NodeID "gateway-1" -Role "gateway" -Port 8000 -ExeName "gateway.exe" -WithBonusWorkers -WithTLS)
Start-DistDbProcess "master" (New-ServiceCommand -NodeID "master-1" -Role "master" -Port 8001 -ExeName "master.exe" -WithBonusWorkers)
Start-DistDbProcess "reducer" (New-ServiceCommand -NodeID "reducer-1" -Role "reducer" -Port 8002 -ExeName "reducer.exe")
Start-DistDbProcess "worker-1" (New-ServiceCommand -NodeID "worker-1" -Role "worker" -Port 8003 -ExeName "slave.exe" -WithDB)
Start-DistDbProcess "worker-2" (New-ServiceCommand -NodeID "worker-2" -Role "worker" -Port 8004 -ExeName "slave.exe" -WithDB)
Start-DistDbProcess "worker-3" (New-ServiceCommand -NodeID "worker-3" -Role "worker" -Port 8005 -ExeName "slave.exe" -WithDB)
Start-DistDbProcess "worker-4" (New-ServiceCommand -NodeID "worker-4" -Role "worker" -Port 8006 -ExeName "slave.exe" -WithDB)

if (Get-Command python -ErrorAction SilentlyContinue) {
    Start-DistDbProcess "python-worker" "`$env:PORT='8091'; Set-Location '$projectRoot'; python '.\bonus\python-worker\worker.py'"
} else {
    Write-Warning "python not found, skipping python-worker"
}

if (Get-Command node -ErrorAction SilentlyContinue) {
    Start-DistDbProcess "node-worker" "`$env:PORT='8092'; Set-Location '$projectRoot'; node '.\bonus\node-worker\worker.js'"
} else {
    Write-Warning "node not found, skipping node-worker"
}

Write-Host ""
Write-Host "Gateway UI: https://127.0.0.1:8000"
Write-Host "All database nodes use XAMPP MySQL on $MySQLHost`:$MySQLPort with isolated logical namespaces per node."
