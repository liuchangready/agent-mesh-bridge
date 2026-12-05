
using System;
using System.ComponentModel;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Collections;
using System.Collections.Generic;
using System.Web.Script.Serialization;

internal static class WindowsJob
{
    private const uint KillOnClose = 0x2000;
    private const uint NoWindow = 0x08000000;
    private const uint ExtendedStartup = 0x00080000;
    private const uint CreateSuspended = 0x00000004;
    private const uint WaitTimeout = 258;
    private const uint OwnerAccess = 0x00101000; // SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION
    private const uint JobAllAccess = 0x001F001F;
    private const uint ProcessAssignQuota = 0x0100;
    private const uint ProcessTerminate = 0x0001;
    private const uint ProcessSynchronize = 0x00100000;

    [StructLayout(LayoutKind.Sequential)]
    private struct BasicLimits
    {
        internal long ProcessTime, JobTime;
        internal uint Flags;
        internal UIntPtr MinimumWorkingSet, MaximumWorkingSet;
        internal uint ActiveLimit;
        internal UIntPtr Affinity;
        internal uint Priority, Scheduling;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct ExtendedLimits
    {
        internal BasicLimits Basic;
        internal ulong ReadOps, WriteOps, OtherOps, ReadBytes, WriteBytes, OtherBytes;
        internal UIntPtr ProcessMemory, JobMemory, PeakProcessMemory, PeakJobMemory;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct Accounting
    {
        internal long User, Kernel, PeriodUser, PeriodKernel;
        internal uint Faults, Total, Active, Terminated;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct Startup
    {
        internal uint Size;
        internal IntPtr Reserved, Desktop, Title;
        internal uint X, Y, XSize, YSize, XCount, YCount, Fill, Flags;
        internal ushort Show, ReservedBytes;
        internal IntPtr ReservedData, Input, Output, Error, Attributes;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct Child
    {
        internal IntPtr Process, Thread;
        internal uint Pid, Tid;
    }

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern IntPtr CreateJobObjectW(IntPtr attributes, IntPtr name);
    [DllImport("kernel32.dll", EntryPoint = "CreateJobObjectW", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern IntPtr CreateNamedJobObjectW(IntPtr attributes, string name);
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern IntPtr OpenJobObjectW(uint access, bool inherit, string name);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool AssignProcessToJobObject(IntPtr job, IntPtr process);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool IsProcessInJob(IntPtr process, IntPtr job, out bool result);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool SetInformationJobObject(IntPtr job, int kind, ref ExtendedLimits info, int size);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool QueryInformationJobObject(IntPtr job, int kind, out Accounting info, int size, IntPtr returned);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool TerminateJobObject(IntPtr job, uint exitCode);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern IntPtr OpenProcess(uint access, bool inherit, uint pid);
    [DllImport("ntdll.dll")]
    private static extern int NtQuerySystemInformation(int informationClass, IntPtr buffer, int length, out int returnLength);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool TerminateProcess(IntPtr process, uint exitCode);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern uint WaitForSingleObject(IntPtr handle, uint milliseconds);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern uint ResumeThread(IntPtr thread);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetExitCodeProcess(IntPtr process, out uint code);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetProcessTimes(IntPtr process, out long created, out long exited, out long kernel, out long user);
    [DllImport("kernel32.dll")]
    private static extern bool CloseHandle(IntPtr handle);
    [DllImport("kernel32.dll")]
    private static extern IntPtr GetCurrentProcess();
    [DllImport("kernel32.dll")]
    private static extern uint GetCurrentProcessId();
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern IntPtr GetStdHandle(int kind);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool DuplicateHandle(IntPtr sourceProcess, IntPtr source, IntPtr targetProcess,
        out IntPtr target, uint access, bool inherit, uint flags);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool InitializeProcThreadAttributeList(IntPtr list, int count, uint flags, ref IntPtr bytes);
    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool UpdateProcThreadAttribute(IntPtr list, uint flags, IntPtr kind, IntPtr data,
        IntPtr bytes, IntPtr previous, IntPtr returned);
    [DllImport("kernel32.dll")]
    private static extern void DeleteProcThreadAttributeList(IntPtr list);
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern bool CreateProcessW(string application, StringBuilder commandLine, IntPtr processAttributes,
        IntPtr threadAttributes, bool inherit, uint flags, IntPtr environment, string directory,
        ref Startup startup, out Child child);

    private static void Check(bool ok, string operation)
    {
        if (!ok) throw new Win32Exception(Marshal.GetLastWin32Error(), operation);
    }

    private static bool Exited(IntPtr process, uint wait)
    {
        uint state = WaitForSingleObject(process, wait);
        Check(state == 0 || state == WaitTimeout, "WaitForSingleObject");
        return state == 0;
    }

    private static IntPtr InheritStream(int stream)
    {
        IntPtr self = GetCurrentProcess();
        IntPtr copy;
        Check(DuplicateHandle(self, GetStdHandle(stream), self, out copy, 0, true, 2), "Duplicate standard stream");
        return copy;
    }

    private static string Quote(string arg)
    {
        var text = new StringBuilder("\"");
        int backslashes = 0;
        foreach (char ch in arg)
        {
            if (ch == '\\') { backslashes++; continue; }
            text.Append('\\', ch == '"' ? 2 * backslashes + 1 : backslashes);
            text.Append(ch);
            backslashes = 0;
        }
        return text.Append('\\', 2 * backslashes).Append('"').ToString();
    }

    private static Child Launch(IntPtr job, string[] args, bool inheritedJob = false, int commandIndex = 4)
    {
        var info = new Startup { Size = (uint)Marshal.SizeOf(typeof(Startup)), Flags = 0x100 };
        IntPtr bytes = IntPtr.Zero;
        IntPtr jobAttribute = IntPtr.Zero;
        IntPtr streams = IntPtr.Zero;
        bool initialized = false;
        try
        {
            info.Input = InheritStream(-10);
            info.Output = InheritStream(-11);
            info.Error = InheritStream(-12);
            InitializeProcThreadAttributeList(IntPtr.Zero, inheritedJob ? 1 : 2, 0, ref bytes);
            info.Attributes = Marshal.AllocHGlobal(bytes);
            Check(InitializeProcThreadAttributeList(info.Attributes, inheritedJob ? 1 : 2, 0, ref bytes), "Initialize process attributes");
            initialized = true;
            if (!inheritedJob)
            {
                jobAttribute = Marshal.AllocHGlobal(IntPtr.Size);
                Marshal.WriteIntPtr(jobAttribute, job);
                Check(UpdateProcThreadAttribute(info.Attributes, 0, (IntPtr)0x2000d, jobAttribute,
                    (IntPtr)IntPtr.Size, IntPtr.Zero, IntPtr.Zero), "Set creation-time job membership");
            }
            streams = Marshal.AllocHGlobal(IntPtr.Size * 3);
            Marshal.WriteIntPtr(streams, 0, info.Input);
            Marshal.WriteIntPtr(streams, IntPtr.Size, info.Output);
            Marshal.WriteIntPtr(streams, IntPtr.Size * 2, info.Error);
            Check(UpdateProcThreadAttribute(info.Attributes, 0, (IntPtr)0x20002, streams,
                (IntPtr)(IntPtr.Size * 3), IntPtr.Zero, IntPtr.Zero), "Restrict inherited standard streams");

            string line;
            string mode = args[3];
            if (mode == "cmd" || mode.EndsWith(":cmd", StringComparison.Ordinal))
            {
                string shell = Environment.GetEnvironmentVariable("ComSpec") ?? "cmd.exe";
                line = Quote(shell) + " /d /s /c \"" + string.Join(" ", args, commandIndex, args.Length - commandIndex) + "\"";
            }
            else
            {
                var fragments = new string[args.Length - commandIndex];
                for (int i = commandIndex; i < args.Length; i++) fragments[i - commandIndex] = Quote(args[i]);
                line = string.Join(" ", fragments);
            }
            Child child;
            Check(CreateProcessW(null, new StringBuilder(line), IntPtr.Zero, IntPtr.Zero, true,
                ExtendedStartup | NoWindow | (inheritedJob ? CreateSuspended : 0), IntPtr.Zero, null, ref info, out child), "Create process in Job Object");
            return child;
        }
        finally
        {
            if (initialized) DeleteProcThreadAttributeList(info.Attributes);
            if (info.Attributes != IntPtr.Zero) Marshal.FreeHGlobal(info.Attributes);
            if (jobAttribute != IntPtr.Zero) Marshal.FreeHGlobal(jobAttribute);
            if (streams != IntPtr.Zero) Marshal.FreeHGlobal(streams);
            if (info.Input != IntPtr.Zero) CloseHandle(info.Input);
            if (info.Output != IntPtr.Zero) CloseHandle(info.Output);
            if (info.Error != IntPtr.Zero) CloseHandle(info.Error);
        }
    }

    private static uint ActiveProcesses(IntPtr job)
    {
        Accounting accounting;
        Check(QueryInformationJobObject(job, 1, out accounting, Marshal.SizeOf(typeof(Accounting)), IntPtr.Zero),
            "Read Job Object active processes");
        return accounting.Active;
    }

    private static void Complete(string prefix, Dictionary<string, object> scope, string result,
        string notStartedPhase = null, string observedGate = null)
    {
        string temporary = prefix + ".tmp";
        using (var receipt = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None))
        {
            byte[] bytes;
            if (scope == null) bytes = Encoding.UTF8.GetBytes("1");
            else {
                var proof = new Dictionary<string, object>(scope);
                proof["gate"] = "closed"; proof["activeProcesses"] = 0; proof["result"] = result;
                proof["receiptSource"] = "windows-job-helper-v1";
                if (result == "not_started") {
                    proof["notStartedPhase"] = notStartedPhase ?? "unclassified";
                    proof["observedGate"] = observedGate ?? "absent";
                }
                proof["completedAt"] = DateTimeOffset.UtcNow.ToString("o", CultureInfo.InvariantCulture);
                long launcherCreated, launcherExited, launcherKernel, launcherUser;
                Check(GetProcessTimes(GetCurrentProcess(), out launcherCreated, out launcherExited, out launcherKernel, out launcherUser), "Read completed launcher identity");
                proof["launcherPid"] = (int)GetCurrentProcessId();
                proof["launcherBirthId"] = launcherCreated.ToString(CultureInfo.InvariantCulture);
                bytes = Encoding.UTF8.GetBytes(new JavaScriptSerializer().Serialize(proof));
            }
            receipt.Write(bytes, 0, bytes.Length);
            receipt.Flush(true);
        }
        File.Move(temporary, prefix + ".done");
    }

    // Publish identity receipts atomically. File.Exists() is used by the
    // controller as the readiness signal, so exposing a CreateNew file before
    // its payload is flushed creates a valid-looking but empty binding window.
    private static void PublishMarker(string prefix, string suffix, string value)
    {
        string target = prefix + suffix;
        string temporary = target + ".tmp." + Guid.NewGuid().ToString("N");
        try {
            using (var stream = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            using (var writer = new StreamWriter(stream, new UTF8Encoding(false)))
            {
                writer.Write(value);
                writer.Flush();
                stream.Flush(true);
            }
            File.Move(temporary, target);
        } catch { try { File.Delete(temporary); } catch {} throw; }
    }

    private static int Main(string[] args)
    {
        if (args.Length == 1 && args[0] == "--merge-host") return MergeHost();
        if (args.Length == 5 && args[0] == "--protect-tree") return ProtectTree(args[1], args[2], args[3], args[4], null);
        if (args.Length == 6 && args[0] == "--protect-tree-v2") return ProtectTree(args[1], args[2], args[3], args[4], args[5]);
        if (args.Length == 5 && args[0] == "--protect-tree-witness") return ProtectTreeWitness(args[1], args[2], args[3], args[4]);
        if (args.Length == 2 && args[0] == "--query-tree") return QueryTree(args[1]);
        if (args.Length == 4 && args[0] == "--query-tree-member") return QueryTreeMember(args[1], args[2], args[3]);
        if (args.Length == 2 && args[0] == "--process-birth") return ProcessBirth(args[1]);
        if (args.Length == 3 && args[0] == "--stop-process") return StopProcess(args[1], args[2]);
        if (args.Length == 4 && args[0] == "--witness-process") return WitnessProcess(args[1], args[2], args[3]);
        if (args.Length == 5 && args[0] == "--witness-process-bound") return WitnessProcess(args[1], args[2], args[3], args[4]);
        if (args.Length == 1 && args[0] == "--process-snapshot") return ProcessSnapshot();
        if (args.Length == 4 && args[0] == "--repository-snapshot") return ProcessSnapshot(args[1], args[2], args[3] == "1");
        if (args.Length < 5) return 125;
        string prefix = args[0];
        IntPtr owner = IntPtr.Zero;
        IntPtr mergeHost = IntPtr.Zero;
        IntPtr job = IntPtr.Zero;
        Child child = new Child();
        Dictionary<string, object> scope = null;
        try
        {
            string mode = args[3];
            bool sharedJob = mode.StartsWith("shared-job:", StringComparison.Ordinal);
            bool planScope = mode == "scope:pm:direct" || mode == "scope:pm:cmd";
            bool scopedMode = mode == "scope:direct" || mode == "scope:cmd" || planScope;
            int commandIndex = 4;
            if (sharedJob && args.Length > 4 && args[4].StartsWith("host:", StringComparison.Ordinal)) {
                string[] hostIdentity = args[4].Split(':'); uint hostPid;
                if (hostIdentity.Length != 3 || !UInt32.TryParse(hostIdentity[1], out hostPid) || hostPid == 0 || String.IsNullOrWhiteSpace(hostIdentity[2]))
                    throw new InvalidOperationException("Invalid merge host identity.");
                mergeHost = OpenProcess(OwnerAccess, false, hostPid);
                Check(mergeHost != IntPtr.Zero, "Open exact merge host");
                long hostCreated, hostExited, hostKernel, hostUser;
                Check(GetProcessTimes(mergeHost, out hostCreated, out hostExited, out hostKernel, out hostUser), "Read merge host identity");
                if (hostCreated.ToString(CultureInfo.InvariantCulture) != hostIdentity[2] || Exited(mergeHost, 0))
                    throw new InvalidOperationException("Merge host identity is changed or exited.");
                commandIndex = 5;
            }
            if (scopedMode)
            {
                try {
                    var candidate = new JavaScriptSerializer().Deserialize<Dictionary<string, object>>(Encoding.UTF8.GetString(Convert.FromBase64String(args[4])));
                    if (candidate == null || Value(candidate, "backend") != "windows-job" ||
                        String.IsNullOrWhiteSpace(Value(candidate, "scopeId")) ||
                        String.IsNullOrWhiteSpace(Value(candidate, "threadId")) ||
                        String.IsNullOrWhiteSpace(Value(candidate, "runId")) ||
                        String.IsNullOrWhiteSpace(Value(candidate, "operationId")) ||
                        String.IsNullOrWhiteSpace(Value(candidate, "launchId")) ||
                        String.IsNullOrWhiteSpace(Value(candidate, "generation")))
                        throw new InvalidOperationException("Windows process scope identity is incomplete.");
                    scope = candidate;
                    commandIndex = 5;
                } catch (Exception error) {
                    throw new InvalidOperationException("Windows process scope reference is invalid.", error);
                }
            }
            owner = OpenProcess(OwnerAccess, false, uint.Parse(args[1], CultureInfo.InvariantCulture));
            if (owner == IntPtr.Zero && Marshal.GetLastWin32Error() == 87) { Complete(prefix, scope, "not_started", "before_bound_failure"); return 125; }
            Check(owner != IntPtr.Zero, "Open Bridge process");
            long created, unused1, unused2, unused3;
            Check(GetProcessTimes(owner, out created, out unused1, out unused2, out unused3), "Read Bridge process identity");
            if (created.ToString(CultureInfo.InvariantCulture) != args[2]) { Complete(prefix, scope, "not_started", "before_bound_failure"); return 125; }

            if (sharedJob)
            {
                string jobName = mode.Substring("shared-job:".Length);
                if (jobName.EndsWith(":cmd", StringComparison.Ordinal)) jobName = jobName.Substring(0, jobName.Length - 4);
                if (String.IsNullOrWhiteSpace(jobName)) throw new InvalidOperationException("Shared merge Job identity is missing.");
                job = OpenJobObjectW(JobAllAccess, false, jobName);
                Check(job != IntPtr.Zero, "Open merge Job Object");
                Check(AssignProcessToJobObject(job, GetCurrentProcess()), "Bind merge launcher to merge Job Object");
                long launcherCreated, launcherExited, launcherKernel, launcherUser;
                Check(GetProcessTimes(GetCurrentProcess(), out launcherCreated, out launcherExited, out launcherKernel, out launcherUser), "Read merge launcher identity");
                string sharedBound = GetCurrentProcessId().ToString(CultureInfo.InvariantCulture) + ":" + launcherCreated.ToString(CultureInfo.InvariantCulture);
                if (scope != null) {
                    var proof = new Dictionary<string, object>(scope);
                    proof["pid"] = (int)GetCurrentProcessId(); proof["birthId"] = launcherCreated.ToString(CultureInfo.InvariantCulture);
                    sharedBound = new JavaScriptSerializer().Serialize(proof);
                }
                // The launcher is now a member of the host-owned Job. Do not
                // retain another Job handle across the admission gate: if the
                // host dies before or during worker creation, KILL_ON_JOB_CLOSE
                // must kill this launcher before it can honor a late .start.
                CloseHandle(job);
                job = IntPtr.Zero;
                if (mergeHost != IntPtr.Zero && Exited(mergeHost, 0)) throw new InvalidOperationException("Merge host exited before launcher binding.");
                PublishMarker(prefix, ".bound", sharedBound);
            }
            else
            {
                job = CreateJobObjectW(IntPtr.Zero, IntPtr.Zero);
                Check(job != IntPtr.Zero, "Create Job Object");
                var limits = new ExtendedLimits { Basic = new BasicLimits { Flags = KillOnClose } };
                Check(SetInformationJobObject(job, 9, ref limits, Marshal.SizeOf(typeof(ExtendedLimits))), "Set Job Object limits");
                if (scope != null) {
                    long launcherCreated, launcherExited, launcherKernel, launcherUser;
                    Check(GetProcessTimes(GetCurrentProcess(), out launcherCreated, out launcherExited, out launcherKernel, out launcherUser), "Read launcher identity");
                    var proof = new Dictionary<string, object>(scope);
                    proof["pid"] = (int)GetCurrentProcessId(); proof["birthId"] = launcherCreated.ToString(CultureInfo.InvariantCulture);
                    PublishMarker(prefix, ".bound", new JavaScriptSerializer().Serialize(proof));
                }
            }

            // The business process starts only after the Bridge has bound this launcher to the run.
            var admission = System.Diagnostics.Stopwatch.StartNew();
            string gatePath = prefix + (scope == null ? ".start" : ".gate");
            while (!File.Exists(gatePath))
            {
                if (File.Exists(prefix + ".stop") || Exited(owner, 20) || (mergeHost != IntPtr.Zero && Exited(mergeHost, 0)) || admission.ElapsedMilliseconds >= 120000)
                {
                    string gateAtEnd = null;
                    try { if (File.Exists(gatePath)) gateAtEnd = File.ReadAllText(gatePath); } catch (Exception) { }
                    string phase = gateAtEnd == "stop" ? "stopped_before_allow" :
                        (gateAtEnd == "allow" ? "cancelled_after_allow" : (Exited(owner, 0) ? "owner_exit_before_gate" : "gate_wait_ended"));
                    Complete(prefix, scope, "not_started", phase, gateAtEnd ?? "absent");
                    return 125;
                }
            }
            if ((scope != null && File.ReadAllText(gatePath) != "allow") || File.Exists(prefix + ".stop") || Exited(owner, 0) || (mergeHost != IntPtr.Zero && Exited(mergeHost, 0)))
            {
                string gateAtEnd = scope == null ? null : File.ReadAllText(gatePath);
                string phase = gateAtEnd == "stop" ? "stopped_before_allow" :
                    (gateAtEnd == "allow" ? "cancelled_after_allow" : "gate_wait_ended");
                Complete(prefix, scope, "not_started", phase, gateAtEnd ?? "absent"); return 125;
            }
            child = Launch(job, args, sharedJob, commandIndex);
            if (sharedJob)
            {
                if (mergeHost != IntPtr.Zero && Exited(mergeHost, 0)) { TerminateProcess(child.Process, 125); throw new InvalidOperationException("Merge host exited during worker creation."); }
                bool childInJob;
                long childCreated, childExited, childKernel, childUser;
                Check(IsProcessInJob(child.Process, job, out childInJob) && childInJob, "Verify merge worker Job membership");
                Check(GetProcessTimes(child.Process, out childCreated, out childExited, out childKernel, out childUser), "Read merge worker identity");
                PublishMarker(prefix, ".child-bound", child.Pid.ToString(CultureInfo.InvariantCulture) + ":" + childCreated.ToString(CultureInfo.InvariantCulture) + ":" + args[3].Substring("shared-job:".Length));
                if (mergeHost != IntPtr.Zero && Exited(mergeHost, 0)) { TerminateProcess(child.Process, 125); throw new InvalidOperationException("Merge host exited before worker resume."); }
                Check(ResumeThread(child.Thread) != UInt32.MaxValue, "Open merge worker start gate after Job identity receipt");
                // The merge host is the sole Job handle guardian. Keeping this
                // launcher handle open would defeat KILL_ON_JOB_CLOSE when the
                // host crashes: this process is itself a Job member and would
                // otherwise keep its worker alive after the owner disappeared.
                CloseHandle(job);
                job = IntPtr.Zero;
            }
            CloseHandle(child.Thread);
            bool cancelled = false;
            while (!Exited(child.Process, 20))
            {
                if (File.Exists(prefix + ".stop") || Exited(owner, 0)) { cancelled = true; break; }
            }

            // A normal CLI exit can leave background tasks behind too.
            if (!sharedJob && (cancelled || (!planScope && ActiveProcesses(job) != 0)))
                Check(TerminateJobObject(job, 125), "Stop Job Object processes");
            if (!Exited(child.Process, 10000)) throw new InvalidOperationException("Job root exit timed out");
            var watch = System.Diagnostics.Stopwatch.StartNew();
            bool planStopRequested = cancelled;
            while (!sharedJob && ActiveProcesses(job) != 0)
            {
                if (planScope && (File.Exists(prefix + ".stop") || Exited(owner, 0)))
                {
                    Check(TerminateJobObject(job, 125), "Stop orphaned plan Job Object processes");
                    if (!planStopRequested) { planStopRequested = true; watch.Restart(); }
                }
                if ((!planScope || planStopRequested) && watch.ElapsedMilliseconds >= 10000) throw new InvalidOperationException("Job descendants did not exit");
                Thread.Sleep(20);
            }
            uint exitCode;
            Check(GetExitCodeProcess(child.Process, out exitCode), "Read child exit code");
            Complete(prefix, scope, "exited");
            return cancelled ? 125 : unchecked((int)exitCode);
        }
        catch (Exception error)
        {
            Console.Error.WriteLine("Bridge Windows Job: " + error.Message);
            if (child.Process == IntPtr.Zero)
            {
                try { if (job == IntPtr.Zero || ActiveProcesses(job) == 0) Complete(prefix, scope,
                    scope == null ? "exited" : "not_started", scope == null ? null : "launch_failed_after_allow",
                    scope == null ? null : "allow"); } catch (Exception) { }
            }
            return 125;
        }
        finally
        {
            if (child.Process != IntPtr.Zero) CloseHandle(child.Process);
            if (job != IntPtr.Zero) CloseHandle(job);
            if (mergeHost != IntPtr.Zero) CloseHandle(mergeHost);
            if (owner != IntPtr.Zero) CloseHandle(owner);
        }
    }

    // Repository scoped locks enroll an already-created root before it is
    // allowed to spawn. The named Job covers processes associated with it and
    // can be reopened for an active-process query. It does not establish
    // coverage of processes created outside the Job through an external agent.
    private static int ProtectTree(string jobName, string pidText, string birthId, string prefix, string bindingText)
    {
        IntPtr job = IntPtr.Zero, processHandle = IntPtr.Zero, ownerHandle = IntPtr.Zero;
        var registered = new Dictionary<string, IntPtr>();
        var acknowledgedRegistrations = new HashSet<string>();
        try
        {
            uint pid = UInt32.Parse(pidText, CultureInfo.InvariantCulture);
            job = CreateNamedJobObjectW(IntPtr.Zero, jobName);
            Check(job != IntPtr.Zero, "Create repository process-tree Job");
            processHandle = OpenProcess(OwnerAccess | ProcessAssignQuota | ProcessTerminate, false, pid);
            Check(processHandle != IntPtr.Zero, "Open repository protected process");
            long created, exited, kernel, user;
            if (bindingText != null)
            {
                var binding = new JavaScriptSerializer().Deserialize<Dictionary<string, object>>(Encoding.UTF8.GetString(Convert.FromBase64String(bindingText)));
                uint ownerPid;
                if (binding == null || Value(binding, "rootPid") != pidText || Value(binding, "rootBirthId") != birthId || Value(binding, "jobName") != jobName ||
                    Value(binding, "prefix") != prefix || !UInt32.TryParse(Value(binding, "ownerPid"), out ownerPid) || ownerPid == 0 || String.IsNullOrWhiteSpace(Value(binding, "ownerBirthId")))
                    throw new InvalidOperationException("Repository guardian startup binding is incomplete.");
                ownerHandle = OpenProcess(OwnerAccess, false, ownerPid);
                Check(ownerHandle != IntPtr.Zero, "Open repository owner");
                Check(GetProcessTimes(ownerHandle, out created, out exited, out kernel, out user), "Read repository owner identity");
                if (created.ToString(CultureInfo.InvariantCulture) != Value(binding, "ownerBirthId")) throw new InvalidOperationException("Repository owner identity changed.");
            }
            Check(GetProcessTimes(processHandle, out created, out exited, out kernel, out user), "Read protected process identity");
            if (created.ToString(CultureInfo.InvariantCulture) != birthId)
                throw new InvalidOperationException("Protected process birth identity changed before Job enrollment.");
            Check(AssignProcessToJobObject(job, processHandle), "Enroll repository process tree in Job");
            PublishMarker(prefix, ".bound", pid.ToString(CultureInfo.InvariantCulture) + ":" + birthId + ":" + jobName);
            long guardianCreated, guardianExited, guardianKernel, guardianUser;
            Check(GetProcessTimes(GetCurrentProcess(), out guardianCreated, out guardianExited, out guardianKernel, out guardianUser), "Read repository guardian identity");
            string sealText = null;
            string drainedText = null;
            System.Diagnostics.Stopwatch sealReadWait = null;
            var sealedNames = new HashSet<string>();
            while (true)
            {
                string directory = Path.GetDirectoryName(Path.GetFullPath(prefix));
                string pattern = Path.GetFileName(prefix) + ".register.*";
                bool unresolvedRegistration = false;
                foreach (string request in Directory.GetFiles(directory, pattern))
                {
                    string name = request.Substring((prefix + ".register.").Length);
                    if (registered.ContainsKey(name)) {
                        string[] acknowledged = name.Split('.');
                        if (!acknowledgedRegistrations.Contains(name)) {
                            try {
                                PublishMarker(prefix, ".accepted." + name, acknowledged[0] + ":" + acknowledged[1] + ":" +
                                    GetCurrentProcessId().ToString(CultureInfo.InvariantCulture) + ":" + guardianCreated.ToString(CultureInfo.InvariantCulture) + ":" + jobName);
                                acknowledgedRegistrations.Add(name);
                            } catch (IOException) { unresolvedRegistration = true; }
                        }
                        continue;
                    }
                    if (sealText != null) throw new InvalidOperationException("Repository guardian received registration after seal.");
                    if (drainedText != null) { File.Delete(prefix + ".drained"); drainedText = null; }
                    string[] parts = name.Split('.'); uint childPid; long expected;
                    if (parts.Length != 2 || !UInt32.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out childPid) || childPid == 0 ||
                        !Int64.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out expected) || expected <= 0)
                        throw new InvalidOperationException("Invalid repository guardian registration identity.");
                    IntPtr child = OpenProcess(OwnerAccess, false, childPid);
                    string failure = null;
                    if (child == IntPtr.Zero) failure = "unavailable:" + Marshal.GetLastWin32Error().ToString(CultureInfo.InvariantCulture);
                    else if (!GetProcessTimes(child, out created, out exited, out kernel, out user)) failure = "identity-unavailable:" + Marshal.GetLastWin32Error().ToString(CultureInfo.InvariantCulture);
                    else if (created != expected) failure = "identity-mismatch";
                    if (failure != null) {
                        if (child != IntPtr.Zero) CloseHandle(child);
                        unresolvedRegistration = true;
                        string failedPath = prefix + ".unconfirmed." + name;
                        if (!File.Exists(failedPath)) PublishMarker(prefix, ".unconfirmed." + name,
                            (bindingText ?? "legacy") + "|" + name + "|" + jobName + "|" +
                            GetCurrentProcessId().ToString(CultureInfo.InvariantCulture) + "|" +
                            guardianCreated.ToString(CultureInfo.InvariantCulture) + "|" + failure);
                        continue;
                    }
                    // A matching, already-signalled handle still witnesses this exact
                    // process; retaining it preserves the exit observation.
                    registered.Add(name, child);
                    try {
                        PublishMarker(prefix, ".accepted." + name, parts[0] + ":" + parts[1] + ":" +
                            GetCurrentProcessId().ToString(CultureInfo.InvariantCulture) + ":" + guardianCreated.ToString(CultureInfo.InvariantCulture) + ":" + jobName);
                        acknowledgedRegistrations.Add(name);
                    } catch (IOException) { unresolvedRegistration = true; }
                }
                bool registrationsCommitted = true;
                if (unresolvedRegistration) registrationsCommitted = false;
                foreach (string name in registered.Keys) if (!File.Exists(prefix + ".committed." + name)) { registrationsCommitted = false; break; }
                if (bindingText != null) {
                    string guardianIdentity = GetCurrentProcessId().ToString(CultureInfo.InvariantCulture) + "|" + guardianCreated.ToString(CultureInfo.InvariantCulture);
                    string rootName = pidText + "." + birthId;
                    if (Exited(processHandle, 0) && !File.Exists(prefix + ".observed-exit." + rootName))
                        PublishMarker(prefix, ".observed-exit." + rootName, bindingText + "|" + rootName + "|" + guardianIdentity + "|" + jobName);
                    foreach (var pair in registered) if (Exited(pair.Value, 0) && !File.Exists(prefix + ".observed-exit." + pair.Key))
                        PublishMarker(prefix, ".observed-exit." + pair.Key, bindingText + "|" + pair.Key + "|" + guardianIdentity + "|" + jobName);
                }
                bool ownerExitedWithoutSeal = bindingText != null && sealText == null && Exited(ownerHandle, 0);
                if (bindingText != null && sealText == null && File.Exists(prefix + ".seal"))
                {
                    string candidate;
                    try { candidate = File.ReadAllText(prefix + ".seal", Encoding.UTF8); }
                    catch (IOException error)
                    {
                        // A published seal can briefly be unavailable while Windows scans the new file.
                        // Keep the exact process handles until it can be read and validated.
                        int code = error.HResult & 0xffff;
                        if (code != 32 && code != 33) throw;
                        if (sealReadWait == null) sealReadWait = System.Diagnostics.Stopwatch.StartNew();
                        if (sealReadWait.ElapsedMilliseconds >= 10000) throw;
                        Thread.Sleep(20);
                        continue;
                    }
                    var seal = new JavaScriptSerializer().Deserialize<Dictionary<string, object>>(candidate);
                    var names = seal != null && seal.ContainsKey("children") ? seal["children"] as IList : null;
                    if (seal == null || Value(seal, "binding") != bindingText || Value(seal, "guardianPid") != GetCurrentProcessId().ToString(CultureInfo.InvariantCulture) ||
                        Value(seal, "guardianBirthId") != guardianCreated.ToString(CultureInfo.InvariantCulture) || Value(seal, "finalScan") != "complete" ||
                        names == null || !registrationsCommitted || drainedText == null)
                        throw new InvalidOperationException("Repository guardian seal identity or registration state is invalid.");
                    foreach (object value in names) if (!(value is string) || !sealedNames.Add((string)value)) throw new InvalidOperationException("Repository guardian seal contains an invalid or duplicate identity.");
                    if (sealedNames.Count != registered.Count) throw new InvalidOperationException("Repository guardian seal registration count differs.");
                    foreach (string name in registered.Keys) if (!sealedNames.Contains(name)) throw new InvalidOperationException("Repository guardian seal omits a registered identity.");
                    sealText = candidate;
                    PublishMarker(prefix, ".sealed", sealText);
                }
                if ((registrationsCommitted || ownerExitedWithoutSeal) && ActiveProcesses(job) == 0)
                {
                    bool allExited = Exited(processHandle, 0);
                    foreach (IntPtr child in registered.Values) if (!Exited(child, 0)) { allExited = false; break; }
                    if (allExited && bindingText == null) return 0;
                    if (allExited && bindingText != null && sealText == null && !ownerExitedWithoutSeal && drainedText == null)
                    {
                        var names = new List<string>(registered.Keys); names.Sort(StringComparer.Ordinal);
                        drainedText = bindingText + "|" + GetCurrentProcessId().ToString(CultureInfo.InvariantCulture) + "|" +
                            guardianCreated.ToString(CultureInfo.InvariantCulture) + "|" + String.Join(",", names.ToArray());
                        PublishMarker(prefix, ".drained", drainedText);
                    }
                    if (allExited && bindingText != null && sealText != null)
                    {
                        if (drainedText == null) throw new InvalidOperationException("Repository seal was not preceded by a drained handle set.");
                        var receipt = new Dictionary<string, object> { { "version", 1 }, { "binding", bindingText }, { "seal", sealText },
                            { "drained", drainedText }, { "result", "exited" }, { "activeProcesses", 0 }, { "completedAt", DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture) } };
                        PublishMarker(prefix, ".proof", new JavaScriptSerializer().Serialize(receipt));
                        return 0;
                    }
                    if (allExited && ownerExitedWithoutSeal && sealText == null) return 0;
                }
                Thread.Sleep(20);
            }
        }
        catch (Exception error)
        {
            Console.Error.WriteLine("Bridge repository Job: " + error.Message);
            return 125;
        }
        finally
        {
            foreach (IntPtr child in registered.Values) CloseHandle(child);
            if (ownerHandle != IntPtr.Zero) CloseHandle(ownerHandle);
            if (processHandle != IntPtr.Zero) CloseHandle(processHandle);
            if (job != IntPtr.Zero) CloseHandle(job);
        }
    }

    // Experimental registration primitive. This does not publish an owner
    // receipt and is not used to admit repository transactions.
    private static int ProtectTreeWitness(string jobName, string pidText, string birthId, string prefix)
    {
        IntPtr job = IntPtr.Zero;
        var handles = new Dictionary<string, IntPtr>();
        try
        {
            uint pid;
            if (!UInt32.TryParse(pidText, NumberStyles.None, CultureInfo.InvariantCulture, out pid) || pid == 0 || String.IsNullOrWhiteSpace(birthId)) return 125;
            job = CreateNamedJobObjectW(IntPtr.Zero, jobName);
            Check(job != IntPtr.Zero, "Create witness Job");
            IntPtr root = OpenProcess(OwnerAccess | ProcessAssignQuota | ProcessTerminate, false, pid);
            Check(root != IntPtr.Zero, "Open witness root");
            handles.Add(pidText + "." + birthId, root);
            long created, exited, kernel, user;
            Check(GetProcessTimes(root, out created, out exited, out kernel, out user), "Read witness root identity");
            if (created.ToString(CultureInfo.InvariantCulture) != birthId || Exited(root, 0)) return 125;
            Check(AssignProcessToJobObject(job, root), "Enroll witness root");
            PublishMarker(prefix, ".bound", pidText + ":" + birthId + ":" + jobName);
            bool closed = false;
            while (true)
            {
                if (!closed)
                {
                    string directory = Path.GetDirectoryName(Path.GetFullPath(prefix));
                    string pattern = Path.GetFileName(prefix) + ".register.*";
                    foreach (string request in Directory.GetFiles(directory, pattern))
                    {
                        string name = request.Substring((prefix + ".register.").Length);
                        if (handles.ContainsKey(name)) continue;
                        string[] parts = name.Split('.'); uint childPid; long expected;
                        if (parts.Length != 2 || !UInt32.TryParse(parts[0], NumberStyles.None, CultureInfo.InvariantCulture, out childPid) || childPid == 0 ||
                            !Int64.TryParse(parts[1], NumberStyles.None, CultureInfo.InvariantCulture, out expected) || expected <= 0) return 125;
                        IntPtr child = OpenProcess(OwnerAccess, false, childPid);
                        if (child == IntPtr.Zero) return 125;
                        handles.Add(name, child);
                        Check(GetProcessTimes(child, out created, out exited, out kernel, out user), "Read registered witness identity");
                        if (created != expected || Exited(child, 0)) return 125;
                        PublishMarker(prefix, ".accepted." + name, parts[0] + ":" + parts[1]);
                    }
                    if (File.Exists(prefix + ".close-registration")) {
                        closed = true;
                        PublishMarker(prefix, ".registration-closed", "1");
                    }
                }
                if (closed && ActiveProcesses(job) == 0)
                {
                    bool allExited = true;
                    foreach (IntPtr handle in handles.Values) if (!Exited(handle, 0)) { allExited = false; break; }
                    if (allExited) { PublishMarker(prefix, ".all-handles-exited", "1"); return 0; }
                }
                Thread.Sleep(20);
            }
        }
        catch (Exception error) { Console.Error.WriteLine("Bridge tree witness: " + error.Message); return 125; }
        finally {
            foreach (IntPtr handle in handles.Values) CloseHandle(handle);
            if (job != IntPtr.Zero) CloseHandle(job);
        }
    }

    private static int QueryTreeMember(string jobName, string pidText, string birthId)
    {
        IntPtr job = IntPtr.Zero, process = IntPtr.Zero;
        try {
            uint pid;
            if (!UInt32.TryParse(pidText, NumberStyles.None, CultureInfo.InvariantCulture, out pid) || pid == 0) return 125;
            job = OpenJobObjectW(JobAllAccess, false, jobName);
            if (job == IntPtr.Zero) return 125;
            process = OpenProcess(OwnerAccess, false, pid);
            if (process == IntPtr.Zero) return 125;
            long created, exited, kernel, user; bool member;
            if (!GetProcessTimes(process, out created, out exited, out kernel, out user) ||
                created.ToString(CultureInfo.InvariantCulture) != birthId || !IsProcessInJob(process, job, out member)) return 125;
            return member ? 0 : 3;
        } catch { return 125; }
        finally { if (process != IntPtr.Zero) CloseHandle(process); if (job != IntPtr.Zero) CloseHandle(job); }
    }

    // An opt-in primitive for a future repository supervisor. The process
    // handle stays open from the identity check through the observed exit.
    // These markers alone are not a repository-tree release receipt.
    private static int WitnessProcess(string pidText, string birthId, string prefix, string binding = null)
    {
        uint pid;
        if (!UInt32.TryParse(pidText, NumberStyles.None, CultureInfo.InvariantCulture, out pid) || pid == 0 ||
            String.IsNullOrWhiteSpace(birthId) || String.IsNullOrWhiteSpace(prefix)) return 125;
        IntPtr process = OpenProcess(OwnerAccess, false, pid);
        if (process == IntPtr.Zero) return 125;
        try
        {
            long created, exited, kernel, user;
            Check(GetProcessTimes(process, out created, out exited, out kernel, out user), "Read witness process identity");
            if (created.ToString(CultureInfo.InvariantCulture) != birthId || Exited(process, 0)) return 125;
            string identity = pidText + ":" + birthId + (binding == null ? "" : "|" + binding);
            PublishMarker(prefix, ".bound", identity);
            if (!Exited(process, UInt32.MaxValue)) return 125;
            PublishMarker(prefix, ".exited", identity);
            return 0;
        }
        catch (Exception error) { Console.Error.WriteLine("Bridge process witness: " + error.Message); return 125; }
        finally { CloseHandle(process); }
    }

    // Identity validation, termination and waiting all use the same kernel
    // handle. A recycled numeric PID can never redirect the termination.
    private static int StopProcess(string pidText, string birthId)
    {
        uint pid;
        if (!UInt32.TryParse(pidText, NumberStyles.None, CultureInfo.InvariantCulture, out pid) || pid == 0 || String.IsNullOrWhiteSpace(birthId)) return 125;
        IntPtr process = OpenProcess(OwnerAccess | ProcessTerminate, false, pid);
        if (process == IntPtr.Zero) return Marshal.GetLastWin32Error() == 87 ? 2 : 125;
        try
        {
            long created, exited, kernel, user;
            if (!GetProcessTimes(process, out created, out exited, out kernel, out user)) return 125;
            if (created.ToString(CultureInfo.InvariantCulture) != birthId) return 2;
            if (Exited(process, 0)) return 0;
            if (!TerminateProcess(process, 1) && !Exited(process, 0)) return 125;
            return Exited(process, 5000) ? 0 : 125;
        }
        catch { return 125; }
        finally { CloseHandle(process); }
    }

    // SystemProcessInformation returns parent PID and the full native creation
    // FILETIME in the same kernel snapshot, avoiding CIM's truncated dates.
    private static int ProcessSnapshot(string rootPidText = null, string rootBirthText = null, bool allowExitedRoot = false)
    {
        IntPtr buffer = IntPtr.Zero;
        var witnesses = new List<IntPtr>();
        try
        {
            int size = 1024 * 1024, used = 0, status;
            while (true)
            {
                buffer = Marshal.AllocHGlobal(size);
                status = NtQuerySystemInformation(5, buffer, size, out used);
                if (status == 0) break;
                Marshal.FreeHGlobal(buffer); buffer = IntPtr.Zero;
                if (status != unchecked((int)0xC0000004) || size >= 268435456) return 125;
                size = Math.Max(size * 2, used + 65536);
            }
            var rows = new List<Dictionary<string, object>>();
            int offset = 0;
            int pidOffset = IntPtr.Size == 8 ? 80 : 68;
            int parentOffset = pidOffset + IntPtr.Size;
            while (true)
            {
                if (offset < 0 || offset + parentOffset + IntPtr.Size > size) return 125;
                IntPtr entry = IntPtr.Add(buffer, offset);
                int next = Marshal.ReadInt32(entry, 0);
                long created = Marshal.ReadInt64(entry, 32);
                long pid = IntPtr.Size == 8 ? Marshal.ReadInt64(entry, pidOffset) : (uint)Marshal.ReadInt32(entry, pidOffset);
                long parent = IntPtr.Size == 8 ? Marshal.ReadInt64(entry, parentOffset) : (uint)Marshal.ReadInt32(entry, parentOffset);
                rows.Add(new Dictionary<string, object> { { "ProcessId", pid }, { "ParentProcessId", parent },
                    { "Created", created.ToString(CultureInfo.InvariantCulture) } });
                if (next == 0) break;
                if (next < parentOffset + IntPtr.Size || offset > size - next) return 125;
                offset += next;
            }
            if (rootPidText != null)
            {
                long rootPid, rootBirth;
                if (!Int64.TryParse(rootPidText, out rootPid) || rootPid <= 0 || !Int64.TryParse(rootBirthText, out rootBirth) || rootBirth <= 0) return 125;
                var rootRow = rows.Find(row => (long)row["ProcessId"] == rootPid);
                if (rootRow == null && !allowExitedRoot) return 125;
                if (rootRow != null && (string)rootRow["Created"] != rootBirthText) return 125;
                var queue = new Queue<KeyValuePair<long, long>>();
                var seen = new HashSet<long>(); seen.Add(rootPid); queue.Enqueue(new KeyValuePair<long, long>(rootPid, rootBirth));
                while (queue.Count > 0)
                {
                    var parent = queue.Dequeue();
                    foreach (var row in rows)
                    {
                        long childPid = (long)row["ProcessId"], parentPid = (long)row["ParentProcessId"], childBirth;
                        if (parentPid != parent.Key || childPid <= 0 || seen.Contains(childPid)) continue;
                        if (!Int64.TryParse((string)row["Created"], out childBirth) || childBirth <= 0) return 125;
                        if (childBirth < parent.Value) continue;
                        IntPtr witness = OpenProcess(OwnerAccess, false, (uint)childPid);
                        if (witness == IntPtr.Zero) return 125;
                        witnesses.Add(witness);
                        long created, exited, kernel, user;
                        if (!GetProcessTimes(witness, out created, out exited, out kernel, out user) || created != childBirth) return 125;
                        seen.Add(childPid); queue.Enqueue(new KeyValuePair<long, long>(childPid, childBirth));
                    }
                }
            }
            Console.WriteLine(new JavaScriptSerializer { MaxJsonLength = Int32.MaxValue }.Serialize(rows));
            if (rootPidText != null) Console.ReadLine();
            return 0;
        }
        catch (Exception error) { Console.Error.WriteLine(error.Message); return 125; }
        finally { foreach (IntPtr witness in witnesses) CloseHandle(witness); if (buffer != IntPtr.Zero) Marshal.FreeHGlobal(buffer); }
    }

    private static int ProcessBirth(string pidText)
    {
        uint pid;
        if (!UInt32.TryParse(pidText, NumberStyles.None, CultureInfo.InvariantCulture, out pid) || pid == 0) return 125;
        const uint queryLimitedInformation = 0x1000;
        IntPtr process = OpenProcess(queryLimitedInformation, false, pid);
        if (process == IntPtr.Zero)
            return Marshal.GetLastWin32Error() == 87 ? 2 : 125;
        try
        {
            long created, exited, kernel, user;
            if (!GetProcessTimes(process, out created, out exited, out kernel, out user)) return 125;
            Console.WriteLine(created.ToString(CultureInfo.InvariantCulture));
            return 0;
        }
        finally { CloseHandle(process); }
    }

    // Exit codes: 0 means the exact named boundary has no active processes;
    // 2 means its durable kernel object is absent (also empty after the bound
    // receipt has been written); 3 means active; 125 means unknown/error.
    private static int QueryTree(string jobName)
    {
        IntPtr job = OpenJobObjectW(JobAllAccess, false, jobName);
        if (job == IntPtr.Zero) return Marshal.GetLastWin32Error() == 2 ? 2 : 125;
        try { return ActiveProcesses(job) == 0 ? 0 : 3; }
        catch (Exception error) { Console.Error.WriteLine(error.Message); return 125; }
        finally { CloseHandle(job); }
    }

    // A single native process serves all V2 try-lock requests from one Bridge
    // process. Mutexes are acquired with zero wait on this thread (ownership is
    // thread-affine) and remain owned until an identity-matched release request
    // or stdio EOF. No PowerShell/CIM process is involved in the hot path.
    private sealed class Lease
    {
        internal Mutex Mutex;
        internal IntPtr Job;
        internal string JobName;
        internal string Token;
        internal string StatePath;
        internal string IndexPath;
        internal string HostBirthId;
        internal int HostPid;
        internal Dictionary<string, object> Identity;
        internal Dictionary<string, object> CleanupIdentity;
        internal bool IsCleanup;
        internal Dictionary<string, Dictionary<string, object>> Launchers = new Dictionary<string, Dictionary<string, object>>(StringComparer.OrdinalIgnoreCase);
        internal Dictionary<string, IntPtr> LauncherHandles = new Dictionary<string, IntPtr>(StringComparer.OrdinalIgnoreCase);
        internal bool Quarantined;
        internal bool AdmissionClosed;
        internal bool StopExitConfirmed;
    }

    private static string CurrentBirthId()
    {
        long created, exited, kernel, user;
        Check(GetProcessTimes(GetCurrentProcess(), out created, out exited, out kernel, out user), "Read merge host process identity");
        return created.ToString(CultureInfo.InvariantCulture);
    }

    private static Dictionary<string, object> ReadLeaseEvidence(string file)
    {
        if (String.IsNullOrEmpty(file) || !File.Exists(file)) return null;
        return new JavaScriptSerializer().Deserialize<Dictionary<string, object>>(File.ReadAllText(file, Encoding.UTF8));
    }

    private static void WriteEvidenceFile(string file, Dictionary<string, object> evidence)
    {
        string directory = Path.GetDirectoryName(file);
        if (!Path.IsPathRooted(file) || String.IsNullOrEmpty(directory)) throw new InvalidOperationException("Merge host state path must be absolute.");
        Directory.CreateDirectory(directory);
        string temporary = file + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            byte[] data = new UTF8Encoding(false).GetBytes(new JavaScriptSerializer().Serialize(evidence));
            using (var stream = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            { stream.Write(data, 0, data.Length); stream.Flush(true); }
            if (File.Exists(file)) File.Replace(temporary, file, null);
            else File.Move(temporary, file);
        }
        finally { try { if (File.Exists(temporary)) File.Delete(temporary); } catch (Exception) { } }
    }

    private static void WriteLeaseEvidence(Lease lease, Dictionary<string, object> evidence)
    {
        // The immutable per-lease receipt is the durable proof consumed by its run.
        // The shared index only points at the current/latest lease and is never used
        // as historical proof after another owner acquires the mutex.
        WriteEvidenceFile(lease.StatePath, evidence);
        evidence["receiptPath"] = lease.StatePath;
        WriteEvidenceFile(lease.IndexPath, evidence);
    }

    private static string Value(Dictionary<string, object> value, string key)
    {
        return value != null && value.ContainsKey(key) ? Convert.ToString(value[key], CultureInfo.InvariantCulture) : null;
    }

    private static bool SameOptional(Dictionary<string, object> left, Dictionary<string, object> right, string key)
    {
        return Value(left, key) == Value(right, key);
    }

    private static bool ValidRunIdentity(Dictionary<string, object> identity)
    {
        var target = identity != null && identity.ContainsKey("deliveryTarget")
            ? identity["deliveryTarget"] as Dictionary<string, object> : null;
        string branch = Value(target, "branch");
        string repository = Value(target, "repositoryPath");
        string reference = Value(target, "ref");
        object generation = identity != null && identity.ContainsKey("generation") ? identity["generation"] : null;
        long generationNumber;
        try { generationNumber = Convert.ToInt64(generation, CultureInfo.InvariantCulture); }
        catch { return false; }
        return !String.IsNullOrWhiteSpace(Value(identity, "threadId")) &&
            !String.IsNullOrWhiteSpace(Value(identity, "runId")) &&
            !String.IsNullOrWhiteSpace(Value(identity, "operationId")) && generationNumber > 0 &&
            !String.IsNullOrWhiteSpace(branch) && reference == "refs/heads/" + branch &&
            !branch.Contains("..") && !branch.Contains("@{") && Path.IsPathRooted(repository);
    }

    private static bool SameRunIdentity(Dictionary<string, object> left, Dictionary<string, object> right)
    {
        if (!ValidRunIdentity(left) || !ValidRunIdentity(right) ||
            Value(left, "threadId") != Value(right, "threadId") ||
            Value(left, "runId") != Value(right, "runId") ||
            Value(left, "operationId") != Value(right, "operationId")) return false;
        try
        {
            if (Convert.ToInt64(left["generation"], CultureInfo.InvariantCulture) != Convert.ToInt64(right["generation"], CultureInfo.InvariantCulture)) return false;
        }
        catch { return false; }
        var lt = left["deliveryTarget"] as Dictionary<string, object>;
        var rt = right["deliveryTarget"] as Dictionary<string, object>;
        return SameOptional(lt, rt, "branch") && SameOptional(lt, rt, "ref") &&
            SameOptional(lt, rt, "repositoryPath") && SameOptional(lt, rt, "checkoutPath") && SameOptional(lt, rt, "baseCommit");
    }

    private static bool ValidCleanupIdentity(Dictionary<string, object> identity)
    {
        int ownerPid;
        return !String.IsNullOrWhiteSpace(Value(identity, "threadId")) &&
            !String.IsNullOrWhiteSpace(Value(identity, "cleanupToken")) &&
            Int32.TryParse(Value(identity, "ownerPid"), out ownerPid) && ownerPid > 0 &&
            !String.IsNullOrWhiteSpace(Value(identity, "ownerBirthId")) &&
            !String.IsNullOrWhiteSpace(Value(identity, "storageDir")) && Path.IsPathRooted(Value(identity, "storageDir")) &&
            !String.IsNullOrWhiteSpace(Value(identity, "tombstonePath")) && Path.IsPathRooted(Value(identity, "tombstonePath"));
    }

    private static bool LiveOwnerMatches(Dictionary<string, object> identity)
    {
        int pid;
        if (!Int32.TryParse(Value(identity, "ownerPid"), out pid) || pid <= 0) return false;
        IntPtr process = OpenProcess(OwnerAccess, false, (uint)pid);
        if (process == IntPtr.Zero) return false;
        try
        {
            long created, exited, kernel, user;
            return GetProcessTimes(process, out created, out exited, out kernel, out user) &&
                created.ToString(CultureInfo.InvariantCulture) == Value(identity, "ownerBirthId") && !Exited(process, 0);
        }
        finally { CloseHandle(process); }
    }

    private static bool TombstoneAuthorizesCleanup(Dictionary<string, object> identity, string indexPath)
    {
        if (!ValidCleanupIdentity(identity) || !LiveOwnerMatches(identity)) return false;
        string tombstonePath = Path.GetFullPath(Value(identity, "tombstonePath"));
        string expectedPath = Path.GetFullPath(Path.Combine(Value(identity, "storageDir"), "deleted_tasks.log"));
        if (!String.Equals(tombstonePath, expectedPath, StringComparison.OrdinalIgnoreCase) || !File.Exists(tombstonePath)) return false;

        Dictionary<string, object> latest = null;
        try
        {
            var serializer = new JavaScriptSerializer { MaxJsonLength = 32 * 1024 * 1024 };
            using (var reader = new StreamReader(new FileStream(tombstonePath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite)))
            {
                string line;
                while ((line = reader.ReadLine()) != null)
                {
                    if (String.IsNullOrWhiteSpace(line)) continue;
                    var record = serializer.Deserialize<Dictionary<string, object>>(line);
                    if (record == null) return false;
                    if (Value(record, "threadId") == Value(identity, "threadId")) latest = record;
                }
            }
        }
        catch (Exception) { return false; }

        if (latest == null || Value(latest, "cleanupToken") != Value(identity, "cleanupToken") ||
            Value(latest, "cleanupComplete") == "True") return false;
        var manifest = latest.ContainsKey("cleanupManifest") ? latest["cleanupManifest"] as Dictionary<string, object> : null;
        var thread = manifest != null && manifest.ContainsKey("thread") ? manifest["thread"] as Dictionary<string, object> : null;
        if (manifest == null || Value(manifest, "token") != Value(identity, "cleanupToken") ||
            (Value(manifest, "stage") != "pending" && Value(manifest, "stage") != "running") ||
            thread == null ||
            Value(thread, "threadId") != Value(identity, "threadId")) return false;
        var worktree = thread.ContainsKey("worktree") ? thread["worktree"] as Dictionary<string, object> : null;
        if (worktree == null || Value(worktree, "taskBranch") != "mesh/task/" + Value(identity, "threadId") ||
            String.IsNullOrWhiteSpace(Value(worktree, "path")) || !Path.IsPathRooted(Value(worktree, "path"))) return false;
        if (Value(manifest, "stage") == "running")
        {
            var owner = manifest.ContainsKey("owner") ? manifest["owner"] as Dictionary<string, object> : null;
            if (Value(owner, "pid") != Value(identity, "ownerPid") || Value(owner, "birthId") != Value(identity, "ownerBirthId")) return false;
        }
        return true;
    }

    private static bool SameCleanupIdentity(Dictionary<string, object> left, Dictionary<string, object> right)
    {
        return ValidCleanupIdentity(left) && ValidCleanupIdentity(right) &&
            Value(left, "threadId") == Value(right, "threadId") && Value(left, "cleanupToken") == Value(right, "cleanupToken") &&
            Value(left, "ownerPid") == Value(right, "ownerPid") && Value(left, "ownerBirthId") == Value(right, "ownerBirthId") &&
            String.Equals(Path.GetFullPath(Value(left, "storageDir")), Path.GetFullPath(Value(right, "storageDir")), StringComparison.OrdinalIgnoreCase) &&
            Value(left, "tombstonePath") == Value(right, "tombstonePath");
    }

    private static bool ExactReleasedReceipt(Dictionary<string, object> receipt, string mutexName)
    {
        int hostPid;
        if (receipt == null || Value(receipt, "version") != "2" || Value(receipt, "state") != "released" || Value(receipt, "mutexName") != mutexName ||
            (receipt.ContainsKey("activeProcesses") && Value(receipt, "activeProcesses") != "0") ||
            String.IsNullOrWhiteSpace(Value(receipt, "token")) || String.IsNullOrWhiteSpace(Value(receipt, "jobName")) ||
            !Int32.TryParse(Value(receipt, "hostPid"), out hostPid) || hostPid <= 0 || String.IsNullOrWhiteSpace(Value(receipt, "hostBirthId"))) return false;
        var run = receipt.ContainsKey("run") ? receipt["run"] as Dictionary<string, object> : null;
        var proof = receipt.ContainsKey("releaseProof") ? receipt["releaseProof"] as Dictionary<string, object> : null;
        // Version 2 merge hosts deployed before cleanup leases wrote launcher
        // evidence only on the top-level release receipt. Keep that exact
        // format readable; when proof.launchers exists, validate and cross-
        // check it as well. Cleanup receipts always require proof.launchers.
        object proofLaunchers;
        bool hasProofLaunchers = proof != null && proof.TryGetValue("launchers", out proofLaunchers);
        if (proof == null || !CompleteFinishedLaunchers(receipt, Value(receipt, "jobName")) ||
            (hasProofLaunchers && (!CompleteFinishedLaunchers(proof, Value(receipt, "jobName")) || !SameLaunchers(receipt, proof))) ||
            Value(proof, "token") != Value(receipt, "token") ||
            Value(proof, "mutexName") != mutexName || Value(proof, "jobName") != Value(receipt, "jobName") ||
            Value(proof, "hostPid") != Value(receipt, "hostPid") || Value(proof, "hostBirthId") != Value(receipt, "hostBirthId") ||
            Value(proof, "subtreeExitConfirmed") != "True" || Value(proof, "activeProcesses") != "0") return false;
        var proofRun = proof.ContainsKey("run") ? proof["run"] as Dictionary<string, object> : null;
        return SameRunIdentity(run, proofRun);
    }

    private static bool ExactCleanupRelease(Dictionary<string, object> receipt, string mutexName)
    {
        int hostPid;
        if (receipt == null || Value(receipt, "version") != "2" || Value(receipt, "state") != "released" || Value(receipt, "mutexName") != mutexName ||
            String.IsNullOrWhiteSpace(Value(receipt, "token")) || String.IsNullOrWhiteSpace(Value(receipt, "jobName")) ||
            !Int32.TryParse(Value(receipt, "hostPid"), out hostPid) || hostPid <= 0 || String.IsNullOrWhiteSpace(Value(receipt, "hostBirthId")) ||
            Value(receipt, "activeProcesses") != "0" || !CompleteFinishedLaunchers(receipt, Value(receipt, "jobName"))) return false;
        var cleanup = receipt.ContainsKey("cleanup") ? receipt["cleanup"] as Dictionary<string, object> : null;
        var proof = receipt.ContainsKey("releaseProof") ? receipt["releaseProof"] as Dictionary<string, object> : null;
        var proofCleanup = proof != null && proof.ContainsKey("cleanup") ? proof["cleanup"] as Dictionary<string, object> : null;
        return proof != null && CompleteFinishedLaunchers(proof, Value(receipt, "jobName")) && SameLaunchers(receipt, proof) &&
            Value(proof, "token") == Value(receipt, "token") && Value(proof, "mutexName") == mutexName &&
            Value(proof, "jobName") == Value(receipt, "jobName") && Value(proof, "hostPid") == Value(receipt, "hostPid") && Value(proof, "hostBirthId") == Value(receipt, "hostBirthId") &&
            Value(proof, "subtreeExitConfirmed") == "True" && Value(proof, "activeProcesses") == "0" && SameCleanupIdentity(cleanup, proofCleanup);
    }

    private static bool IndexedReceiptMatches(Dictionary<string, object> index, string indexPath, string mutexName)
    {
        if (!ExactReleasedReceipt(index, mutexName)) return false;
        string receiptPath = Value(index, "receiptPath");
        string token = Value(index, "token");
        if (String.IsNullOrWhiteSpace(receiptPath) || String.IsNullOrWhiteSpace(token)) return false;
        string directory = Path.GetFullPath(indexPath.Replace(".native-host.json", ".native-receipts"));
        string fullPath = Path.GetFullPath(receiptPath);
        if (!String.Equals(Path.GetDirectoryName(fullPath), directory, StringComparison.OrdinalIgnoreCase) ||
            !String.Equals(Path.GetFileName(fullPath), token + ".json", StringComparison.OrdinalIgnoreCase)) return false;
        Dictionary<string, object> historical;
        try { historical = ReadLeaseEvidence(fullPath); }
        catch { return false; }
        return ExactReleasedReceipt(historical, mutexName) && Value(historical, "version") == Value(index, "version") &&
            Value(historical, "mutexName") == Value(index, "mutexName") && Value(historical, "activeProcesses") == Value(index, "activeProcesses") &&
            Value(historical, "token") == token &&
            Value(historical, "jobName") == Value(index, "jobName") && Value(historical, "hostPid") == Value(index, "hostPid") &&
            Value(historical, "hostBirthId") == Value(index, "hostBirthId") &&
            SameLaunchers(historical, index) &&
            SameRunIdentity(historical.ContainsKey("run") ? historical["run"] as Dictionary<string, object> : null,
                index.ContainsKey("run") ? index["run"] as Dictionary<string, object> : null);
    }

    private static bool IndexedCleanupReceiptMatches(Dictionary<string, object> index, string indexPath, string mutexName)
    {
        if (!ExactCleanupRelease(index, mutexName)) return false;
        string receiptPath = Value(index, "receiptPath"); string token = Value(index, "token");
        if (String.IsNullOrWhiteSpace(receiptPath) || String.IsNullOrWhiteSpace(token)) return false;
        string directory = Path.GetFullPath(indexPath.Replace(".native-host.json", ".native-receipts"));
        string fullPath = Path.GetFullPath(receiptPath);
        if (!String.Equals(Path.GetDirectoryName(fullPath), directory, StringComparison.OrdinalIgnoreCase) ||
            !String.Equals(Path.GetFileName(fullPath), token + ".json", StringComparison.OrdinalIgnoreCase)) return false;
        Dictionary<string, object> historical;
        try { historical = ReadLeaseEvidence(fullPath); } catch { return false; }
        return ExactCleanupRelease(historical, mutexName) && Value(historical, "version") == Value(index, "version") &&
            Value(historical, "mutexName") == Value(index, "mutexName") && Value(historical, "activeProcesses") == Value(index, "activeProcesses") &&
            Value(historical, "token") == token &&
            Value(historical, "jobName") == Value(index, "jobName") &&
            Value(historical, "hostPid") == Value(index, "hostPid") && Value(historical, "hostBirthId") == Value(index, "hostBirthId") &&
            SameLaunchers(historical, index) &&
            SameCleanupIdentity(historical.ContainsKey("cleanup") ? historical["cleanup"] as Dictionary<string, object> : null,
                index.ContainsKey("cleanup") ? index["cleanup"] as Dictionary<string, object> : null);
    }

    private static IList Launchers(Dictionary<string, object> receipt)
    {
        return receipt != null && receipt.ContainsKey("launchers") ? receipt["launchers"] as IList : null;
    }

    private static bool CompleteFinishedLaunchers(Dictionary<string, object> receipt, string jobName)
    {
        IList launchers = Launchers(receipt);
        if (launchers == null || String.IsNullOrWhiteSpace(jobName)) return false;
        foreach (object value in launchers)
        {
            var launcher = value as Dictionary<string, object>;
            int pid;
            Guid id;
            string launcherId = Value(launcher, "id");
            string prefix = Value(launcher, "prefix");
            if (launcher == null || !Guid.TryParse(launcherId, out id) ||
                String.IsNullOrWhiteSpace(prefix) || !Path.IsPathRooted(prefix) ||
                Path.GetFileName(prefix) != "bridge-job-" + launcherId ||
                Value(launcher, "jobName") != jobName || Value(launcher, "state") != "finished" ||
                !Int32.TryParse(Value(launcher, "pid"), out pid) || pid <= 0 ||
                String.IsNullOrWhiteSpace(Value(launcher, "birthId"))) return false;
        }
        return true;
    }

    private static bool SameLaunchers(Dictionary<string, object> left, Dictionary<string, object> right)
    {
        IList a = Launchers(left); IList b = Launchers(right);
        if (a == null || b == null || a.Count != b.Count) return false;
        var byId = new Dictionary<string, Dictionary<string, object>>(StringComparer.OrdinalIgnoreCase);
        foreach (object value in a)
        {
            var launcher = value as Dictionary<string, object>;
            string id = Value(launcher, "id");
            if (launcher == null || String.IsNullOrWhiteSpace(id) || byId.ContainsKey(id)) return false;
            byId[id] = launcher;
        }
        foreach (object value in b)
        {
            var launcher = value as Dictionary<string, object>;
            string id = Value(launcher, "id");
            Dictionary<string, object> original;
            if (launcher == null || !byId.TryGetValue(id ?? "", out original) ||
                Value(original, "prefix") != Value(launcher, "prefix") || Value(original, "state") != Value(launcher, "state") ||
                Value(original, "pid") != Value(launcher, "pid") || Value(original, "birthId") != Value(launcher, "birthId") ||
                Value(original, "jobName") != Value(launcher, "jobName")) return false;
        }
        return true;
    }

    private static object[] LauncherEvidence(Lease lease)
    {
        var values = new List<object>();
        foreach (var launcher in lease.Launchers.Values) values.Add(launcher);
        return values.ToArray();
    }

    private static Dictionary<string, object> LeaseEvidence(string name, Lease lease, string state, Dictionary<string, object> releaseProof = null)
    {
        var evidence = new Dictionary<string, object> {
            { "version", 2 }, { "mutexName", name }, { "token", lease.Token }, { "state", state },
            { "hostPid", lease.HostPid }, { "hostBirthId", lease.HostBirthId }, { "jobName", lease.JobName },
            { "launchers", LauncherEvidence(lease) }, { "receiptPath", lease.StatePath }, { "updatedAt", DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture) }
        };
        if (state == "released") evidence["activeProcesses"] = 0;
        if (lease.AdmissionClosed) evidence["admissionClosed"] = true;
        if (lease.StopExitConfirmed) evidence["stopExitConfirmed"] = true;
        if (lease.Identity != null) evidence["run"] = lease.Identity;
        if (lease.CleanupIdentity != null) evidence["cleanup"] = lease.CleanupIdentity;
        if (releaseProof != null) evidence["releaseProof"] = releaseProof;
        return evidence;
    }

    private static Dictionary<string, object> ReleaseProof(string name, Lease lease, string reason)
    {
        return new Dictionary<string, object> {
            { "token", lease.Token }, { "mutexName", name }, { "hostPid", lease.HostPid },
            { "hostBirthId", lease.HostBirthId }, { "jobName", lease.JobName }, { "run", lease.Identity }, { "cleanup", lease.CleanupIdentity },
            { "launchers", LauncherEvidence(lease) },
            { "activeProcesses", 0 }, { "subtreeExitConfirmed", true }, { "reason", reason },
            { "confirmedAt", DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture) },
        };
    }

    private static bool WaitForJobEmpty(IntPtr job, int timeoutMs)
    {
        var watch = System.Diagnostics.Stopwatch.StartNew();
        while (ActiveProcesses(job) != 0)
        {
            if (watch.ElapsedMilliseconds >= timeoutMs) return false;
            Thread.Sleep(20);
        }
        return true;
    }

    private static bool ConfirmRegisteredLaunchersExited(Lease lease, int timeoutMs)
    {
        var watch = System.Diagnostics.Stopwatch.StartNew();
        foreach (var pair in lease.Launchers)
        {
            if (Value(pair.Value, "state") == "finished") continue;
            if (Value(pair.Value, "state") != "active") return false;
            IntPtr process;
            if (!lease.LauncherHandles.TryGetValue(pair.Key, out process) || process == IntPtr.Zero) return false;
            long created, exited, kernel, user;
            if (!GetProcessTimes(process, out created, out exited, out kernel, out user) ||
                created.ToString(CultureInfo.InvariantCulture) != Value(pair.Value, "birthId")) return false;
            int remaining = timeoutMs - (int)watch.ElapsedMilliseconds;
            if (remaining < 0 || !Exited(process, (uint)remaining)) return false;
            pair.Value["state"] = "finished";
            CloseHandle(process); lease.LauncherHandles.Remove(pair.Key);
        }
        return true;
    }

    private static bool RequestMatchesLease(Dictionary<string, object> request, Lease lease)
    {
        string requestPath = Value(request, "statePath");
        string token = Value(request, "token");
        var identity = request.ContainsKey("identity") ? request["identity"] as Dictionary<string, object> : null;
        var cleanup = request.ContainsKey("identity") ? request["identity"] as Dictionary<string, object> : null;
        if (lease != null && lease.IsCleanup)
            return !lease.Quarantined && lease.Token == token &&
                String.Equals(Path.GetFullPath(requestPath ?? ""), Path.GetFullPath(lease.StatePath), StringComparison.OrdinalIgnoreCase) &&
                SameCleanupIdentity(lease.CleanupIdentity, cleanup);
        return lease != null && !lease.Quarantined && lease.Token == token &&
            String.Equals(Path.GetFullPath(requestPath ?? ""), Path.GetFullPath(lease.StatePath), StringComparison.OrdinalIgnoreCase) &&
            SameRunIdentity(lease.Identity, identity);
    }

    private static bool WriteReleaseAndUnlock(string name, Lease lease, string reason)
    {
        if (lease == null || lease.Quarantined || lease.Job == IntPtr.Zero || ActiveProcesses(lease.Job) != 0) return false;
        foreach (var launcher in lease.Launchers.Values)
            if (Value(launcher, "state") != "finished") return false;
        WriteLeaseEvidence(lease, LeaseEvidence(name, lease, "released", ReleaseProof(name, lease, reason)));
        lease.Mutex.ReleaseMutex();
        lease.Mutex.Dispose();
        CloseHandle(lease.Job);
        lease.Job = IntPtr.Zero;
        return true;
    }

    private static int MergeHost()
    {
        var serializer = new JavaScriptSerializer();
        var leases = new Dictionary<string, Lease>(StringComparer.OrdinalIgnoreCase);
        try
        {
            string line;
            while ((line = Console.ReadLine()) != null)
            {
                object id = null;
                var reply = new Dictionary<string, object>();
                try
                {
                    var request = serializer.Deserialize<Dictionary<string, object>>(line);
                    id = request.ContainsKey("id") ? request["id"] : null;
                    reply["id"] = id;
                    string operation = Convert.ToString(request["operation"], CultureInfo.InvariantCulture);
                    string name = Convert.ToString(request["name"], CultureInfo.InvariantCulture);
                    string token = Convert.ToString(request["token"], CultureInfo.InvariantCulture);
                    reply["operation"] = operation;
                    reply["name"] = name;
                    reply["token"] = token;
                    string statePath = request.ContainsKey("statePath") ? Convert.ToString(request["statePath"], CultureInfo.InvariantCulture) : null;
                    string indexPath = request.ContainsKey("indexPath") ? Convert.ToString(request["indexPath"], CultureInfo.InvariantCulture) : statePath;
                    var identity = request.ContainsKey("identity") ? request["identity"] as Dictionary<string, object> : null;
                    if (String.IsNullOrEmpty(name) || String.IsNullOrEmpty(token)) throw new InvalidOperationException("Missing mutex identity.");
                    if (operation == "acquire")
                    {
                        if (leases.ContainsKey(name)) { reply["status"] = "busy"; }
                        else
                        {
                            var mutex = new Mutex(false, name);
                            bool held = false;
                            bool abandoned = false;
                            try { held = mutex.WaitOne(0); }
                            catch (AbandonedMutexException) { held = true; abandoned = true; }
                            Dictionary<string, object> prior = null;
                            try { prior = ReadLeaseEvidence(indexPath); }
                            catch (Exception error)
                            {
                                leases.Add(name, new Lease { Mutex = mutex, Token = token, StatePath = statePath, IndexPath = indexPath, HostPid = (int)GetCurrentProcessId(), HostBirthId = CurrentBirthId(), Identity = identity });
                                reply["status"] = "unconfirmed"; reply["error"] = "merge_host_state_unreadable: " + error.Message;
                            }
                            if (!reply.ContainsKey("status"))
                            {
                                if (!ValidRunIdentity(identity) || !Path.IsPathRooted(statePath ?? ""))
                                { mutex.Dispose(); reply["status"] = "error"; reply["error"] = "invalid_merge_run_identity"; }
                                else if (!held) { mutex.Dispose(); reply["status"] = "busy"; }
                                else if ((abandoned && prior == null) || (prior != null && !IndexedReceiptMatches(prior, indexPath, name) && !IndexedCleanupReceiptMatches(prior, indexPath, name)))
                                {
                                    // A receipt marked released but whose immutable history disagrees
                                    // must fail closed without stranding the mutex. No operation is
                                    // admitted while the evidence is inconsistent, and restoring the
                                    // exact durable receipt must permit a clean retry.
                                    if (!abandoned && prior != null && Value(prior, "state") == "released")
                                    { try { mutex.ReleaseMutex(); } catch { } mutex.Dispose(); }
                                    else leases.Add(name, new Lease { Mutex = mutex, Token = token, StatePath = statePath, IndexPath = indexPath, HostPid = (int)GetCurrentProcessId(), HostBirthId = CurrentBirthId(), Identity = identity });
                                    reply["status"] = "unconfirmed"; reply["error"] = abandoned ? "abandoned_mutex_requires_recovery" : "prior_merge_host_receipt_unresolved";
                                }
                                else
                                {
                                    string jobName = "Local\\AgentMeshMergeJob_" + Guid.NewGuid().ToString("N");
                                    IntPtr mergeJob = CreateNamedJobObjectW(IntPtr.Zero, jobName);
                                    Check(mergeJob != IntPtr.Zero, "Create merge Job Object");
                                    var mergeLimits = new ExtendedLimits { Basic = new BasicLimits { Flags = KillOnClose } };
                                    Check(SetInformationJobObject(mergeJob, 9, ref mergeLimits, Marshal.SizeOf(typeof(ExtendedLimits))), "Set merge Job Object limits");
                                    var lease = new Lease { Mutex = mutex, Job = mergeJob, JobName = jobName, Token = token, StatePath = statePath, IndexPath = indexPath, HostPid = (int)GetCurrentProcessId(), HostBirthId = CurrentBirthId(), Identity = identity };
                                    try
                                    {
                                        WriteLeaseEvidence(lease, LeaseEvidence(name, lease, "active"));
                                        leases.Add(name, lease); reply["status"] = "acquired";
                                        reply["jobName"] = jobName; reply["hostPid"] = lease.HostPid; reply["hostBirthId"] = lease.HostBirthId;
                                    }
                                    catch (Exception error)
                                    {
                                        leases.Add(name, lease); reply["status"] = "unconfirmed"; reply["error"] = "merge_host_active_receipt_failed: " + error.Message;
                                    }
                                }
                            }
                        }
                    }
                    else if (operation == "cleanup-acquire")
                    {
                        if (leases.ContainsKey(name)) reply["status"] = "busy";
                        else
                        {
                            if (!Path.IsPathRooted(statePath ?? "") || !Path.IsPathRooted(indexPath ?? "") || !TombstoneAuthorizesCleanup(identity, indexPath))
                                throw new InvalidOperationException("invalid_cleanup_identity");
                            var mutex = new Mutex(false, name); bool held = false; bool abandoned = false;
                            try { held = mutex.WaitOne(0); } catch (AbandonedMutexException) { held = true; abandoned = true; }
                            if (!held) { mutex.Dispose(); reply["status"] = "busy"; }
                            else
                            {
                                Dictionary<string, object> prior = null;
                                try { prior = ReadLeaseEvidence(indexPath); }
                                catch (Exception error) { reply["status"] = "unconfirmed"; reply["error"] = "cleanup_host_state_unreadable: " + error.Message; }
                                bool priorResolved = prior == null || (prior.ContainsKey("run")
                                    ? IndexedReceiptMatches(prior, indexPath, name)
                                    : IndexedCleanupReceiptMatches(prior, indexPath, name));
                                if (!reply.ContainsKey("status") && (abandoned || !priorResolved))
                                {
                                    reply["status"] = "unconfirmed"; reply["error"] = "prior_cleanup_or_merge_receipt_unresolved";
                                }
                                if (!reply.ContainsKey("status"))
                                {
                                    if (!TombstoneAuthorizesCleanup(identity, indexPath))
                                    { reply["status"] = "error"; reply["error"] = "cleanup_tombstone_or_owner_unverified"; }
                                }
                                if (!reply.ContainsKey("status"))
                                {
                                    IntPtr cleanupJob = IntPtr.Zero;
                                    try
                                    {
                                        string jobName = "Local\\AgentMeshCleanupJob_" + Guid.NewGuid().ToString("N");
                                        cleanupJob = CreateNamedJobObjectW(IntPtr.Zero, jobName);
                                        Check(cleanupJob != IntPtr.Zero, "Create cleanup Job Object");
                                        var cleanupLimits = new ExtendedLimits { Basic = new BasicLimits { Flags = KillOnClose } };
                                        Check(SetInformationJobObject(cleanupJob, 9, ref cleanupLimits, Marshal.SizeOf(typeof(ExtendedLimits))), "Set cleanup Job Object limits");
                                        var lease = new Lease { Mutex = mutex, Token = token, StatePath = statePath, IndexPath = indexPath,
                                            Job = cleanupJob, JobName = jobName, HostPid = (int)GetCurrentProcessId(), HostBirthId = CurrentBirthId(), CleanupIdentity = identity, IsCleanup = true };
                                        cleanupJob = IntPtr.Zero;
                                        try { WriteLeaseEvidence(lease, LeaseEvidence(name, lease, "active")); leases.Add(name, lease); reply["status"] = "acquired"; reply["jobName"] = jobName; reply["hostPid"] = lease.HostPid; reply["hostBirthId"] = lease.HostBirthId; }
                                        catch (Exception error) { leases.Add(name, lease); reply["status"] = "unconfirmed"; reply["error"] = "cleanup_active_receipt_failed: " + error.Message; }
                                    }
                                    catch (Exception error)
                                    {
                                        if (cleanupJob != IntPtr.Zero) CloseHandle(cleanupJob);
                                        reply["status"] = "error"; reply["error"] = "cleanup_job_setup_failed: " + error.Message;
                                    }
                                }
                                else
                                {
                                    try { mutex.ReleaseMutex(); } catch { }
                                    mutex.Dispose();
                                }
                            }
                        }
                    }
                    else if (operation == "release")
                    {
                        Lease lease;
                        if (!leases.TryGetValue(name, out lease))
                        { reply["status"] = "not_acquired"; }
                        else if (!RequestMatchesLease(request, lease))
                        { reply["status"] = "error"; reply["error"] = "lease_identity_mismatch"; }
                        else
                        {
                            if (WriteReleaseAndUnlock(name, lease, "matched-release"))
                            {
                                leases.Remove(name);
                                reply["status"] = "released";
                            }
                            else
                            {
                                var active = lease.Job == IntPtr.Zero ? UInt32.MaxValue : ActiveProcesses(lease.Job);
                                var unfinished = new List<string>();
                                foreach (var launcher in lease.Launchers.Values)
                                    if (Value(launcher, "state") != "finished") unfinished.Add(Value(launcher, "id") ?? "unknown");
                                reply["status"] = "unconfirmed";
                                reply["error"] = "merge_job_subtree_not_confirmed_empty: activeProcesses=" + active.ToString(CultureInfo.InvariantCulture) +
                                    "; unfinishedLaunchers=" + String.Join(",", unfinished.ToArray());
                            }
                        }
                    }
                    else if (operation == "cleanup-release")
                    {
                        Lease lease;
                        if (!leases.TryGetValue(name, out lease) || !RequestMatchesLease(request, lease) || !lease.IsCleanup)
                        { reply["status"] = "error"; reply["error"] = "cleanup_identity_mismatch"; }
                        else if (WriteReleaseAndUnlock(name, lease, "matched-cleanup-release")) { leases.Remove(name); reply["status"] = "released"; reply["activeProcesses"] = 0; reply["subtreeExitConfirmed"] = true; }
                        else { reply["status"] = "unconfirmed"; reply["error"] = "cleanup_job_subtree_not_confirmed_empty"; reply["activeProcesses"] = lease.Job == IntPtr.Zero ? UInt32.MaxValue : ActiveProcesses(lease.Job); }
                    }
                    else if (operation == "stop")
                    {
                        Lease lease;
                        if (!leases.TryGetValue(name, out lease) || !RequestMatchesLease(request, lease))
                        { reply["status"] = "error"; reply["error"] = "lease_identity_mismatch"; }
                        else if (lease.Quarantined || lease.Job == IntPtr.Zero)
                        { reply["status"] = "unconfirmed"; reply["error"] = "merge_job_identity_unconfirmed"; }
                        else
                        {
                            // Close admission durably before signaling or taking
                            // any exit evidence. Every delayed reserve/register
                            // in this lease is rejected from this point on.
                            lease.AdmissionClosed = true;
                            WriteLeaseEvidence(lease, LeaseEvidence(name, lease, "active"));
                            if (ActiveProcesses(lease.Job) != 0 && !TerminateJobObject(lease.Job, 125))
                                reply["error"] = "merge_job_termination_unconfirmed";
                            var stopWatch = System.Diagnostics.Stopwatch.StartNew();
                            if (!reply.ContainsKey("error") && WaitForJobEmpty(lease.Job, 10000) &&
                                ConfirmRegisteredLaunchersExited(lease, Math.Max(0, 10000 - (int)stopWatch.ElapsedMilliseconds)))
                            {
                                lease.StopExitConfirmed = true;
                                WriteLeaseEvidence(lease, LeaseEvidence(name, lease, "active"));
                                reply["status"] = "stopped"; reply["activeProcesses"] = 0; reply["subtreeExitConfirmed"] = true;
                            }
                            else
                            {
                                reply["status"] = "unconfirmed";
                                if (!reply.ContainsKey("error")) reply["error"] = "merge_job_subtree_exit_not_confirmed";
                                reply["activeProcesses"] = lease.Job == IntPtr.Zero ? UInt32.MaxValue : ActiveProcesses(lease.Job);
                            }
                        }
                    }
                    else if (operation == "reserve")
                    {
                        Lease lease;
                        if (!leases.TryGetValue(name, out lease) || !RequestMatchesLease(request, lease))
                        { reply["status"] = "error"; reply["error"] = "lease_identity_mismatch"; }
                        else if (lease.AdmissionClosed)
                        { reply["status"] = "error"; reply["error"] = "merge_job_admission_closed"; }
                        else
                        {
                            object launcherValue; request.TryGetValue("launcher", out launcherValue);
                            var launcher = launcherValue as Dictionary<string, object>;
                            string idValue = Value(launcher, "id"); string prefix = Value(launcher, "prefix"); string jobName = Value(launcher, "jobName");
                            Guid parsedId;
                            if (!Guid.TryParse(idValue, out parsedId) || String.IsNullOrWhiteSpace(prefix) || !Path.IsPathRooted(prefix) ||
                                Path.GetFileName(prefix) != "bridge-job-" + idValue || jobName != lease.JobName || lease.Launchers.ContainsKey(idValue))
                            { reply["status"] = "error"; reply["error"] = "invalid_launcher_reservation"; }
                            else
                            {
                                launcher["state"] = "reserved"; lease.Launchers[idValue] = launcher;
                                        WriteLeaseEvidence(lease, LeaseEvidence(name, lease, "active")); reply["status"] = "reserved";
                            }
                        }
                    }
                    else if (operation == "register")
                    {
                        Lease lease;
                        if (!leases.TryGetValue(name, out lease) || !RequestMatchesLease(request, lease))
                        { reply["status"] = "error"; reply["error"] = "lease_identity_mismatch"; }
                        else if (lease.AdmissionClosed)
                        { reply["status"] = "error"; reply["error"] = "merge_job_admission_closed"; }
                        else
                        {
                            object launcherValue;
                            request.TryGetValue("launcher", out launcherValue);
                            var launcher = launcherValue as Dictionary<string, object>;
                            int launcherPid;
                            string launcherId = Value(launcher, "id");
                            Dictionary<string, object> reserved;
                            if (launcher == null || !lease.Launchers.TryGetValue(launcherId ?? "", out reserved) || Value(reserved, "state") != "reserved" ||
                                Value(reserved, "prefix") != Value(launcher, "prefix") ||
                                !Int32.TryParse(Value(launcher, "pid"), out launcherPid) || launcherPid <= 0 || String.IsNullOrWhiteSpace(Value(launcher, "birthId")) ||
                                Value(launcher, "jobName") != lease.JobName || String.IsNullOrWhiteSpace(Value(launcher, "prefix")) || !Path.IsPathRooted(Value(launcher, "prefix")))
                            { reply["status"] = "error"; reply["error"] = "invalid_launcher_identity"; }
                            else
                            {
                                IntPtr process = OpenProcess(0x1000 | ProcessSynchronize, false, (uint)launcherPid);
                                bool keepProcessHandle = false;
                                try
                                {
                                    long created, exited, kernel, user; bool inJob = false;
                                    if (process == IntPtr.Zero || !GetProcessTimes(process, out created, out exited, out kernel, out user) ||
                                        created.ToString(CultureInfo.InvariantCulture) != Value(launcher, "birthId") || !IsProcessInJob(process, lease.Job, out inJob) || !inJob)
                                    { reply["status"] = "unconfirmed"; reply["error"] = "launcher_job_binding_unconfirmed"; }
                                    else
                                    {
                                        launcher["state"] = "active"; lease.Launchers[launcherId] = launcher;
                                        lease.LauncherHandles[launcherId] = process; keepProcessHandle = true;
                                        WriteLeaseEvidence(lease, LeaseEvidence(name, lease, "active"));
                                        reply["status"] = "registered";
                                    }
                                }
                                finally { if (process != IntPtr.Zero && !keepProcessHandle) CloseHandle(process); }
                            }
                        }
                    }
                    else if (operation == "finish")
                    {
                        Lease lease;
                        if (!leases.TryGetValue(name, out lease) || !RequestMatchesLease(request, lease))
                        { reply["status"] = "error"; reply["error"] = "lease_identity_mismatch"; }
                        else
                        {
                            object launcherValue; request.TryGetValue("launcher", out launcherValue);
                            var launcher = launcherValue as Dictionary<string, object>;
                            string launcherId = Value(launcher, "id"); Dictionary<string, object> registered;
                            int launcherPid;
                            if (launcher == null || !lease.Launchers.TryGetValue(launcherId ?? "", out registered) || Value(registered, "state") != "active" ||
                                Value(registered, "pid") != Value(launcher, "pid") || Value(registered, "birthId") != Value(launcher, "birthId") ||
                                !Int32.TryParse(Value(launcher, "pid"), out launcherPid))
                            { reply["status"] = "error"; reply["error"] = "launcher_finish_identity_mismatch"; }
                            else
                            {
                                IntPtr process;
                                if (!lease.LauncherHandles.TryGetValue(launcherId ?? "", out process))
                                { reply["status"] = "unconfirmed"; reply["error"] = "launcher_process_handle_missing"; }
                                else
                                {
                                    long created, exited, kernel, user;
                                    if (!GetProcessTimes(process, out created, out exited, out kernel, out user) ||
                                        created.ToString(CultureInfo.InvariantCulture) != Value(launcher, "birthId") || !Exited(process, 0))
                                    { reply["status"] = "unconfirmed"; reply["error"] = "launcher_exit_unconfirmed"; }
                                    else
                                    {
                                        registered["state"] = "finished"; lease.Launchers[launcherId] = registered;
                                        WriteLeaseEvidence(lease, LeaseEvidence(name, lease, "active"));
                                        CloseHandle(process); lease.LauncherHandles.Remove(launcherId); reply["status"] = "finished";
                                    }
                                }
                            }
                        }
                    }
                    else if (operation == "ping") reply["status"] = "ready";
                    else throw new InvalidOperationException("Unknown merge host operation.");
                }
                catch (Exception error)
                {
                    reply["id"] = id; reply["status"] = "error"; reply["error"] = error.Message;
                }
                Console.WriteLine(serializer.Serialize(reply));
                Console.Out.Flush();
            }
            foreach (var pair in leases)
            {
                var lease = pair.Value;
                try
                {
                    if (lease.Job != IntPtr.Zero)
                    {
                        if (ActiveProcesses(lease.Job) != 0) TerminateJobObject(lease.Job, 125);
                        if (WaitForJobEmpty(lease.Job, 10000) && ConfirmRegisteredLaunchersExited(lease, 10000)) {
                            WriteLeaseEvidence(lease, LeaseEvidence(pair.Key, lease, "active"));
                            WriteReleaseAndUnlock(pair.Key, lease, "stdio-eof");
                        }
                    }
                }
                catch (Exception) { lease.Quarantined = true; }
            }
            return 0;
        }
        catch (Exception error)
        {
            Console.Error.WriteLine("Bridge Windows merge host: " + error.Message);
            return 125;
        }
        finally
        {
            foreach (var lease in leases.Values)
            {
                try { lease.Mutex.Dispose(); } catch (Exception) { }
                try { if (lease.Job != IntPtr.Zero) CloseHandle(lease.Job); } catch (Exception) { }
                foreach (var process in lease.LauncherHandles.Values) try { CloseHandle(process); } catch (Exception) { }
            }
        }
    }
}
