import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { windowsPowerShell } from './windows-process-helper';

export interface WindowsBootEvidence {
  bootRecordId: number;
  bootFileTime: string;
  earliestFileTime: string;
}

const readBoot = `
$ErrorActionPreference = 'Stop'
$provider = 'Microsoft-Windows-Kernel-General'
$boot = Get-WinEvent -FilterHashtable @{ LogName = 'System'; ProviderName = $provider; Id = 12 } -MaxEvents 1
$fields = ([xml]$boot.ToXml()).Event.EventData.Data
$start = ($fields | Where-Object Name -eq 'StartTime').'#text'
$mode = ($fields | Where-Object Name -eq 'BootMode').'#text'
$bootTime = ([DateTimeOffset]::Parse($start, [Globalization.CultureInfo]::InvariantCulture)).ToFileTime()
$os = Get-CimInstance -ClassName Win32_OperatingSystem -Property LastBootUpTime
if ($mode -cne '0' -or $bootTime -ne $os.LastBootUpTime.ToFileTimeUtc() -or $boot.RecordId -le 0) {
  throw 'The Windows kernel startup event does not match the current boot.'
}
$query = "*[System[Provider[@Name='$provider'] and EventID=1 and EventRecordID > $($boot.RecordId)]]"
try {
  $clockChanges = @(Get-WinEvent -LogName System -FilterXPath $query -MaxEvents 257)
} catch {
  if ($_.FullyQualifiedErrorId -notlike 'NoMatchingEventsFound,*') { throw }
  $clockChanges = @()
}
if ($clockChanges.Count -gt 256) { throw 'The boot has too many clock changes to verify.' }
$earliest = $bootTime
foreach ($event in $clockChanges) {
  $newTime = (([xml]$event.ToXml()).Event.EventData.Data | Where-Object Name -eq 'NewTime').'#text'
  $new = ([DateTimeOffset]::Parse($newTime, [Globalization.CultureInfo]::InvariantCulture)).ToFileTime()
  if ($new -lt $earliest) { $earliest = $new }
}
@{ bootRecordId = $boot.RecordId; bootFileTime = [string]$bootTime; earliestFileTime = [string]$earliest } | ConvertTo-Json -Compress
`;

/** Bound the earliest recorded clock time in a verified Windows boot. */
export async function readWindowsBootEvidence(): Promise<WindowsBootEvidence> {
  if (process.platform !== 'win32') throw new Error('Windows boot evidence is only available on Windows.');
  const { stdout } = await promisify(execFile)(windowsPowerShell, ['-NoProfile', '-NonInteractive', '-Command', readBoot], {
    encoding: 'utf8', windowsHide: true, timeout: 15_000, maxBuffer: 32_768,
  });
  const evidence = JSON.parse(stdout) as WindowsBootEvidence;
  if (!Number.isSafeInteger(evidence?.bootRecordId) || evidence.bootRecordId <= 0 ||
      !/^\d{17,19}$/.test(evidence.bootFileTime) || !/^\d{17,19}$/.test(evidence.earliestFileTime) ||
      BigInt(evidence.earliestFileTime) <= 0n || BigInt(evidence.earliestFileTime) > BigInt(evidence.bootFileTime)) {
    throw new Error('Windows did not return valid boot evidence.');
  }
  return evidence;
}
