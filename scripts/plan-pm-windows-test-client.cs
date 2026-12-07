using System;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Web.Script.Serialization;

// Controlled Codex stream and fixed-plan MCP handshake for the Windows isolation fixture.
internal static class PlanPmTestClient
{
    private static readonly JavaScriptSerializer Json = new JavaScriptSerializer();
    private const string Session = "15a4b75e-1455-44a2-bd17-80d20c097794";

    private static string Quote(string value)
    {
        if (value.Contains("\"") || value.EndsWith("\\")) throw new InvalidOperationException("Unexpected fixture path.");
        return "\"" + value + "\"";
    }

    private static string RoundTrip(Process server, string request)
    {
        server.StandardInput.WriteLine(request);
        server.StandardInput.Flush();
        var pending = server.StandardOutput.ReadLineAsync();
        if (!pending.Wait(15000) || String.IsNullOrEmpty(pending.Result))
            throw new InvalidOperationException("Fixed MCP did not reply.");
        return pending.Result;
    }

    private static T Setting<T>(string[] args, string key)
    {
        string prefix = "mcp_servers.mesh_plan." + key + "=";
        return Json.Deserialize<T>(args.Where((value, index) => index > 0 && args[index - 1] == "-c")
            .Single(value => value.StartsWith(prefix, StringComparison.Ordinal)).Substring(prefix.Length));
    }

    private static string PlanStatus(Process server, int id, string plan, string token)
    {
        return RoundTrip(server, Json.Serialize(new {
            jsonrpc = "2.0", id, method = "tools/call",
            @params = new { name = "plan_get_status", arguments = new { planId = plan, turnToken = token } },
        }));
    }

    private static int Main(string[] args)
    {
        try
        {
            var resumeAt = Array.IndexOf(args, "resume");
            if (resumeAt >= 0 && (resumeAt + 1 >= args.Length || args[resumeAt + 1] != Session))
                throw new InvalidOperationException("The resumed session differs from the original fixture session.");
            string token = Console.In.ReadToEnd().Split('\n').Single(line => line.StartsWith("turnToken: ")).Substring(11).Trim();
            string plan = Environment.GetEnvironmentVariable("MESH_PLAN_ID");
            if (!args.Contains("--ignore-user-config")) throw new InvalidOperationException("The fixture must use only fixed CLI configuration.");
            string node = Setting<string>(args, "command");
            string[] mcp = Setting<string[]>(args, "args");
            if (mcp.Length != 5 || mcp[0] != "--require" || mcp[3] != "--plan-pm" || mcp[4] != plan)
                throw new InvalidOperationException("The fixture MCP connection is not pinned to the guarded plan.");
            string trace = Path.Combine(@"C:\MeshPmResults", "fixture-mcp-" + Process.GetCurrentProcess().Id);
            Directory.CreateDirectory(trace);
            string sessionFile = Path.Combine(Environment.GetEnvironmentVariable("CODEX_HOME"), "fixture-session.txt");
            if (resumeAt >= 0 && File.ReadAllText(sessionFile) != Session)
                throw new InvalidOperationException("Initial fixture session was not persisted in CODEX_HOME.");
            var start = new ProcessStartInfo(node, String.Join(" ", mcp.Select(Quote))) {
                UseShellExecute = false, RedirectStandardInput = true, RedirectStandardOutput = true,
                RedirectStandardError = true, CreateNoWindow = true
            };
            foreach (string key in new[] { "HOME", "USERPROFILE", "TEMP", "TMP" })
                start.EnvironmentVariables[key] = Setting<string>(args, "env." + key);
            start.EnvironmentVariables["MESH_PM_MODULE_TRACE"] = Path.Combine(trace, "modules.jsonl");
            using (var server = Process.Start(start))
            {
                server.ErrorDataReceived += (sender, data) => { if (data.Data != null) Console.Error.WriteLine(data.Data); };
                server.BeginErrorReadLine();
                try
                {
                    string init = RoundTrip(server, "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2024-11-05\",\"capabilities\":{},\"clientInfo\":{\"name\":\"windows-fixture\",\"version\":\"1\"}}}");
                    if (!init.Contains("\"serverInfo\"")) throw new InvalidOperationException("MCP initialize failed.");
                    server.StandardInput.WriteLine("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}");
                    string tools = RoundTrip(server, "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}");
                    if (!tools.Contains("plan_get_status") || tools.Contains("\"dispatch_task\""))
                        throw new InvalidOperationException("Invalid fixed-plan tool surface.");
                    string mismatch = PlanStatus(server, 3, "plan_20261204_195000_5aef1002", token);
                    if (!mismatch.Contains("bound to another plan")) throw new InvalidOperationException("MCP plan mismatch was not rejected.");
                    string badToken = PlanStatus(server, 4, plan, "invalid");
                    if (!badToken.Contains("Invalid or expired PM turn token")) throw new InvalidOperationException("Invalid turn token was not rejected.");
                    string status = PlanStatus(server, 5, plan, token);
                    if (!status.Contains("Windows Sandbox same-plan fixture")) throw new InvalidOperationException("MCP could not read the same plan from the configured profile: " + status);
                    File.WriteAllLines(Path.Combine(trace, "handshake.jsonl"), new[] { init, tools, mismatch, badToken, status });
                }
                finally
                {
                    server.StandardInput.Close();
                    if (!server.WaitForExit(5000)) server.Kill();
                    server.WaitForExit(5000);
                }
            }
            if (resumeAt < 0) File.WriteAllText(sessionFile, Session);
            Console.WriteLine(Json.Serialize(new { type = "thread.started", thread_id = Session }));
            Console.WriteLine(Json.Serialize(new {
                type = "item.completed",
                item = new { id = "result", type = "agent_message", text = "fixed MCP verified" },
            }));
            Console.WriteLine(Json.Serialize(new { type = "turn.completed", usage = new { } }));
            return 0;
        }
        catch (Exception error)
        {
            Console.Error.WriteLine(error.ToString());
            return 1;
        }
    }
}
