"""Ontop: a Virtual Knowledge Graph (VKG) SPARQL-to-SQL engine (Apache-2.0).

Maps typed Delta node/edge tables via a native Ontop OBDA mapping (mappings/supply_chain.obda.tmpl)
and executes SPARQL 1.1 queries rewritten to Databricks SQL on a SQL warehouse over JDBC.
"""
from __future__ import annotations

import base64
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import zipfile
from pathlib import Path

from .. import warehouse
from ..graph_schema import table_names
from .base import Adapter, RunResult, TranslateError, Unsupported

ONTOP_VERSION = "5.5.0"
ONTOP_URL = f"https://github.com/ontop/ontop/releases/download/ontop-{ONTOP_VERSION}/ontop-cli-{ONTOP_VERSION}.zip"
JDBC_VERSION = "2.7.3"
JDBC_URL = f"https://repo1.maven.org/maven2/com/databricks/databricks-jdbc/{JDBC_VERSION}/databricks-jdbc-{JDBC_VERSION}.jar"

MAPPINGS_DIR = Path(__file__).resolve().parent.parent.parent / "mappings"
OBDA_TMPL = MAPPINGS_DIR / "supply_chain.obda.tmpl"

_DRIVER_SHIM_JAVA = r"""
package com.databricks.client.jdbc;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.Enumeration;
import java.util.Properties;
import java.util.logging.Logger;

public class Driver implements java.sql.Driver {
    private static final java.sql.Driver REAL_DRIVER;
    private static final int TIMEOUT_SEC = Integer.getInteger("graphbench.statement.timeout", 600);

    static {
        try {
            String jarPath = System.getProperty("graphbench.real.jdbc.jar");
            if (jarPath == null || jarPath.isEmpty()) {
                throw new IllegalStateException("Missing -Dgraphbench.real.jdbc.jar");
            }
            URL jarUrl = new File(jarPath).toURI().toURL();
            ClassLoader parent = Driver.class.getClassLoader();
            URLClassLoader child = new URLClassLoader(new URL[]{jarUrl}, parent) {
                @Override
                protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                    if (name.startsWith("java.") || name.startsWith("javax.")
                            || name.startsWith("jdk.") || name.startsWith("sun.")
                            || name.startsWith("com.sun.")
                            || name.startsWith("org.ietf.") || name.startsWith("org.omg.")
                            || name.startsWith("org.w3c.") || name.startsWith("org.xml.")) {
                        return super.loadClass(name, resolve);
                    }
                    Class<?> c = findLoadedClass(name);
                    if (c == null) {
                        try {
                            c = findClass(name);
                        } catch (ClassNotFoundException e) {
                            return super.loadClass(name, resolve);
                        }
                    }
                    if (resolve) resolveClass(c);
                    return c;
                }
            };
            REAL_DRIVER = (java.sql.Driver) Class.forName("com.databricks.client.jdbc.Driver", true, child)
                    .getDeclaredConstructor().newInstance();
            Enumeration<java.sql.Driver> existing = DriverManager.getDrivers();
            while (existing.hasMoreElements()) {
                java.sql.Driver d = existing.nextElement();
                if (d.getClass().getClassLoader() == child) {
                    DriverManager.deregisterDriver(d);
                }
            }
            DriverManager.registerDriver(new Driver());
        } catch (Exception e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @Override
    public boolean acceptsURL(String url) throws SQLException {
        return REAL_DRIVER.acceptsURL(url);
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        Connection c = REAL_DRIVER.connect(url, info);
        if (c != null) {
            try (Statement st = c.createStatement()) {
                st.execute("SET use_cached_result = false");
                st.execute("SET STATEMENT_TIMEOUT = " + TIMEOUT_SEC);
            }
        }
        return c;
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
        return REAL_DRIVER.getPropertyInfo(url, info);
    }

    @Override public int getMajorVersion() { return REAL_DRIVER.getMajorVersion(); }
    @Override public int getMinorVersion() { return REAL_DRIVER.getMinorVersion(); }
    @Override public boolean jdbcCompliant() { return REAL_DRIVER.jdbcCompliant(); }
    @Override public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        return REAL_DRIVER.getParentLogger();
    }
}
"""

_BRIDGE_JAVA = r"""
import it.unibz.inf.ontop.injection.OntopSQLOWLAPIConfiguration;
import it.unibz.inf.ontop.rdf4j.repository.OntopRepository;
import it.unibz.inf.ontop.rdf4j.repository.OntopRepositoryConnection;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.TupleQueryResult;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

public class GraphBenchOntopBridge {


    private static String jsonStr(String s) {
        if (s == null) return "null";
        StringBuilder sb = new StringBuilder(s.length() + 8);
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            switch (ch) {
                case '"': sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\b': sb.append("\\b"); break;
                case '\f': sb.append("\\f"); break;
                case '\n': sb.append("\\n"); break;
                case '\r': sb.append("\\r"); break;
                case '\t': sb.append("\\t"); break;
                default:
                    if (ch < 0x20) sb.append(String.format("\\u%04x", (int) ch));
                    else sb.append(ch);
            }
        }
        sb.append('"');
        return sb.toString();
    }

    private static String jsonVal(Value v) {
        if (v == null) return "null";
        if (v instanceof Literal) {
            Literal lit = (Literal) v;
            IRI dt = lit.getDatatype();
            String label = lit.getLabel();
            if (XSD.BOOLEAN.equals(dt)) {
                return ("true".equalsIgnoreCase(label) || "1".equals(label)) ? "true" : "false";
            }
            if (XSD.INTEGER.equals(dt) || XSD.INT.equals(dt) || XSD.LONG.equals(dt)
                    || XSD.SHORT.equals(dt) || XSD.BYTE.equals(dt)
                    || XSD.NON_NEGATIVE_INTEGER.equals(dt) || XSD.POSITIVE_INTEGER.equals(dt)) {
                try {
                    return Long.toString(Long.parseLong(label.trim()));
                } catch (NumberFormatException ignored) {
                    return new BigDecimal(label.trim()).toPlainString();
                }
            }
            if (XSD.DECIMAL.equals(dt)) {
                BigDecimal bd = new BigDecimal(label.trim());
                if (bd.stripTrailingZeros().scale() <= 0) {
                    try { return Long.toString(bd.longValueExact()); } catch (ArithmeticException ignored) {}
                }
                return bd.toPlainString();
            }
            if (XSD.DOUBLE.equals(dt) || XSD.FLOAT.equals(dt)) {
                double d = Double.parseDouble(label.trim());
                if (Double.isFinite(d)) return Double.toString(d);
            }
            return jsonStr(label);
        }
        return jsonStr(v.stringValue());
    }

    private static String classifyError(Throwable t, boolean inReformulate) {
        Throwable cur = t;
        while (cur != null) {
            String cname = cur.getClass().getName();
            String msg = cur.getMessage() == null ? "" : cur.getMessage();
            if (cname.contains("Unsupported") || msg.contains("Unsupported arbitrary length path")
                    || msg.contains("ArbitraryLengthPath")) {
                return "unsupported";
            }
            cur = cur.getCause();
        }
        return inReformulate ? "translate_error" : "error";
    }

    private static String errorChain(Throwable t) {
        StringBuilder sb = new StringBuilder();
        Throwable cur = t;
        while (cur != null) {
            if (sb.length() > 0) sb.append(" <- ");
            sb.append(cur.getClass().getSimpleName()).append(": ").append(cur.getMessage());
            cur = cur.getCause();
        }
        return sb.toString();
    }

    public static void main(String[] args) throws Exception {
        final PrintStream realOut = System.out;
        System.setOut(System.err);
        final String PREFIX = "__GB_JSON__";

        String propsFile = args[0];
        String obdaFile = args[1];

        Class.forName("com.databricks.client.jdbc.Driver");

        long t0 = System.nanoTime();
        OntopSQLOWLAPIConfiguration cfg = OntopSQLOWLAPIConfiguration.defaultBuilder()
                .propertyFile(propsFile)
                .nativeOntopMappingFile(obdaFile)
                .build();

        try (OntopRepository repo = OntopRepository.defaultRepository(cfg)) {
            try {
                repo.init();
            } catch (Throwable t) {
                t.printStackTrace(System.err);
                realOut.println(PREFIX + "{\"ready\":false,\"error\":" + jsonStr(errorChain(t)) + "}");
                realOut.flush();
                return;
            }
            try (OntopRepositoryConnection conn = repo.getConnection()) {
                // Prime one warehouse connection so SET statements run during setup, not run 0
                try (TupleQueryResult warm = conn.prepareTupleQuery(
                        QueryLanguage.SPARQL,
                        "PREFIX sc: <http://graphbench.databricks.com/supply-chain#> "
                        + "SELECT ?id WHERE { ?s a sc:Plant ; sc:id ?id } LIMIT 1").evaluate()) {
                    if (warm.hasNext()) warm.next();
                } catch (Throwable t) {
                    t.printStackTrace(System.err);
                    realOut.println(PREFIX + "{\"ready\":false,\"error\":" + jsonStr(errorChain(t)) + "}");
                    realOut.flush();
                    return;
                }
                double setupMs = (System.nanoTime() - t0) / 1e6;
                realOut.println(PREFIX + "{\"ready\":true,\"setup_ms\":" + String.format(java.util.Locale.ROOT, "%.1f", setupMs) + "}");
                realOut.flush();

                BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
                String line;
                while ((line = in.readLine()) != null) {
                    line = line.trim();
                    if (line.isEmpty()) continue;
                    String sparql = new String(Base64.getDecoder().decode(line), StandardCharsets.UTF_8);
                    boolean inReformulate = true;
                    try {
                        long q0 = System.nanoTime();
                        String sql = conn.reformulateIntoNativeQuery(sparql);
                        long q1 = System.nanoTime();
                        inReformulate = false;
                        StringBuilder rowsJson = new StringBuilder("[");
                        try (TupleQueryResult rs = conn.prepareTupleQuery(QueryLanguage.SPARQL, sparql).evaluate()) {
                            List<String> vars = rs.getBindingNames();
                            boolean firstRow = true;
                            while (rs.hasNext()) {
                                BindingSet bs = rs.next();
                                if (!firstRow) rowsJson.append(',');
                                firstRow = false;
                                rowsJson.append('{');
                                boolean firstCol = true;
                                for (String v : vars) {
                                    if (!firstCol) rowsJson.append(',');
                                    firstCol = false;
                                    rowsJson.append(jsonStr(v)).append(':').append(jsonVal(bs.getValue(v)));
                                }
                                rowsJson.append('}');
                            }
                        }
                        rowsJson.append(']');
                        long q2 = System.nanoTime();
                        double trMs = (q1 - q0) / 1e6;
                        double exMs = (q2 - q1) / 1e6;
                        realOut.println(PREFIX + "{\"status\":\"ok\",\"translate_ms\":"
                                + String.format(java.util.Locale.ROOT, "%.3f", trMs)
                                + ",\"exec_ms\":" + String.format(java.util.Locale.ROOT, "%.3f", exMs)
                                + ",\"sql_chars\":" + sql.length()
                                + ",\"sql\":" + jsonStr(sql)
                                + ",\"rows\":" + rowsJson + "}");
                    } catch (Throwable t) {
                        t.printStackTrace(System.err);
                        realOut.println(PREFIX + "{\"status\":" + jsonStr(classifyError(t, inReformulate))
                                + ",\"error\":" + jsonStr(errorChain(t)) + "}");
                    }
                    realOut.flush();
                }
            }
        }
    }
}
"""

_JAVA_BIN_CACHE: tuple[str, str] | None = None


def _java_tools() -> tuple[str, str]:
    global _JAVA_BIN_CACHE
    if _JAVA_BIN_CACHE is not None:
        return _JAVA_BIN_CACHE
    java_home = os.environ.get("JAVA_HOME")
    java_candidates = [os.path.join(java_home, "bin", "java")] if java_home else []
    javac_candidates = [os.path.join(java_home, "bin", "javac")] if java_home else []
    java_candidates += [shutil.which("java"), "/usr/bin/java"]
    javac_candidates += [shutil.which("javac"), "/usr/bin/javac"]
    java_bin = next((p for p in java_candidates if p and os.path.exists(p)), None)
    javac_bin = next((p for p in javac_candidates if p and os.path.exists(p)), None)
    if not java_bin or not javac_bin:
        raise RuntimeError(f"Java JDK (java + javac) required for ontop_warehouse (java={java_bin}, javac={javac_bin})")
    _JAVA_BIN_CACHE = (java_bin, javac_bin)
    return _JAVA_BIN_CACHE


def _download(url: str, dst: Path) -> None:
    if dst.exists() and dst.stat().st_size > 0:
        return
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_suffix(dst.suffix + ".part")
    urllib.request.urlretrieve(url, tmp)
    os.replace(tmp, dst)


def _ontop_base_dir() -> Path:
    env_dir = os.environ.get("GRAPHBENCH_ONTOP_DIR")
    if env_dir:
        return Path(env_dir)
    parent = Path(os.environ.get("GRAPHBENCH_DATA_DIR") or tempfile.gettempdir())
    uid = os.geteuid() if hasattr(os, "geteuid") else 0
    candidate = parent / f"graphbench_ontop_u{uid}"
    try:
        candidate.mkdir(parents=True, exist_ok=True)
        probe = candidate / ".write_test"
        probe.write_text("ok")
        probe.unlink()
        return candidate
    except OSError:
        return Path(tempfile.mkdtemp(prefix="graphbench_ontop_"))


def ensure_ontop() -> tuple[Path, str, Path]:
    """Download Ontop 5.5.0 CLI + Databricks JDBC 2.7.3 and compile the bridge & JDBC shim once."""
    base = _ontop_base_dir()
    ontop_home = base / f"ontop-{ONTOP_VERSION}"
    jdbc_path = base / f"databricks-jdbc-{JDBC_VERSION}.jar"
    lock_done = ontop_home / ".ready"
    java_bin, javac_bin = _java_tools()
    if not lock_done.exists() or not jdbc_path.exists():
        zip_path = base / f"ontop-cli-{ONTOP_VERSION}.zip"
        _download(ONTOP_URL, zip_path)
        _download(JDBC_URL, jdbc_path)
        if not (ontop_home / "lib").exists():
            tmp_dir = base / f"ontop-{ONTOP_VERSION}.tmp"
            if tmp_dir.exists():
                shutil.rmtree(tmp_dir)
            with zipfile.ZipFile(zip_path) as zf:
                zf.extractall(tmp_dir)
            if ontop_home.exists():
                shutil.rmtree(ontop_home)
            os.replace(tmp_dir, ontop_home)
        lock_done.write_text(ONTOP_VERSION)

    # Ensure real databricks-jdbc JAR is NOT in ontop_home/jdbc so bridge Driver shim always wins
    ontop_jdbc_copy = ontop_home / "jdbc" / jdbc_path.name
    if ontop_jdbc_copy.exists():
        ontop_jdbc_copy.unlink()

    bridge_dir = base / "bridge"
    bridge_dir.mkdir(parents=True, exist_ok=True)
    src_file = bridge_dir / "GraphBenchOntopBridge.java"
    cls_file = bridge_dir / "GraphBenchOntopBridge.class"
    shim_file = bridge_dir / "com" / "databricks" / "client" / "jdbc" / "Driver.java"
    shim_cls = bridge_dir / "com" / "databricks" / "client" / "jdbc" / "Driver.class"
    shim_file.parent.mkdir(parents=True, exist_ok=True)
    cp = f"{bridge_dir}:{ontop_home / 'lib' / '*'}:{ontop_home / 'jdbc' / '*'}"
    if (not src_file.exists() or src_file.read_text() != _BRIDGE_JAVA or not cls_file.exists()
            or not shim_file.exists() or shim_file.read_text() != _DRIVER_SHIM_JAVA or not shim_cls.exists()):
        src_file.write_text(_BRIDGE_JAVA)
        shim_file.write_text(_DRIVER_SHIM_JAVA)
        subprocess.run([javac_bin, "-cp", cp, str(shim_file), str(src_file)], check=True)
    return base, cp, jdbc_path


def _quote_sql_table(name: str) -> str:
    return ".".join(f"`{p.strip('`')}`" for p in name.split("."))


def render_obda(nodes_table: str, edges_table: str) -> str:
    return (OBDA_TMPL.read_text()
            .replace("{NODES_TABLE}", _quote_sql_table(nodes_table))
            .replace("{EDGES_TABLE}", _quote_sql_table(edges_table)))


def resolve_table_names(catalog: str, schema: str, dataset: str) -> tuple[str, str]:
    """List tables in catalog.schema and confirm the exact Delta tables for dataset without guessing."""
    w = warehouse.workspace_client()
    existing = {t.name for t in w.tables.list(catalog_name=catalog, schema_name=schema)}
    env_prefix = os.environ.get("GRAPHBENCH_TABLE_PREFIX")
    candidates = [env_prefix] if env_prefix is not None else ["spark_", ""]
    for pref in candidates:
        nt_short = f"{pref}nodes_{dataset}"
        et_short = f"{pref}edges_{dataset}"
        if nt_short in existing and et_short in existing:
            return f"{catalog}.{schema}.{nt_short}", f"{catalog}.{schema}.{et_short}"
    nt, et = table_names(catalog, schema, dataset)
    raise RuntimeError(
        f"Missing Delta tables for dataset={dataset!r} in {catalog}.{schema} "
        f"(checked prefix={candidates!r}, expected {nt} and {et}; "
        f"available node/edge tables={sorted(n for n in existing if 'nodes_' in n or 'edges_' in n)})"
    )


class OntopWarehouse(Adapter):
    name = "ontop_warehouse"
    product = "Ontop"
    license = "Apache-2.0"
    track = "sparql"
    query_language = "sparql"
    client_application = "graphbench-ontop"
    deferred_engine_time = True
    known_issues = {
        "q5_vlp_unbounded": (
            "Ontop 5.5.0 does not translate recursive/arbitrary-length SPARQL property paths "
            "((p|^p)+) into SQL (throws OntopUnsupportedInputQueryException)."
        ),
    }

    def __init__(self):
        self._proc: subprocess.Popen[str] | None = None
        self._tmpdir: tempfile.TemporaryDirectory[str] | None = None
        self._stderr_lines: list[str] = []
        self._stderr_thread: threading.Thread | None = None

    def version(self) -> str:
        return ONTOP_VERSION

    def compute(self) -> dict:
        return warehouse.descriptor()

    def setup(self, dataset: str) -> dict:
        _, cp, jdbc_path = ensure_ontop()
        java_bin, _ = _java_tools()
        catalog, schema = warehouse.catalog_schema()
        nodes_t, edges_t = resolve_table_names(catalog, schema, dataset)
        print(f"[ontop_warehouse] confirmed tables for {dataset}: nodes={nodes_t}, edges={edges_t}", flush=True)
        w = warehouse.workspace_client()
        host = w.config.host.replace("https://", "").rstrip("/")
        wid = warehouse.warehouse_id()
        token = w.config.authenticate()["Authorization"].split(" ", 1)[1]
        timeout_s = int(float(os.environ.get("GRAPHBENCH_TIMEOUT_S", "600")))

        self._tmpdir = tempfile.TemporaryDirectory(prefix="graphbench_ontop_")
        tdir = Path(self._tmpdir.name)
        obda_path = tdir / "supply_chain.obda"
        obda_path.write_text(render_obda(nodes_t, edges_t))

        jurl = (
            f"jdbc:databricks://{host}:443/default;transportMode=http;ssl=1;"
            f"httpPath=/sql/1.0/warehouses/{wid};AuthMech=11;Auth_Flow=0;Auth_AccessToken={token};"
            f"ConnCatalog={catalog};ConnSchema={schema};UserAgentEntry={self.client_application}"
        )
        props_path = tdir / "ontop.properties"
        props_path.write_text(
            f"jdbc.url={jurl}\n"
            "jdbc.driver=com.databricks.client.jdbc.Driver\n"
            "jdbc.user=\n"
            "jdbc.password=\n"
        )

        xmx = os.environ.get("GRAPHBENCH_ONTOP_XMX", "2g")
        cmd = [
            java_bin,
            "--add-opens=java.base/java.nio=ALL-UNNAMED",
            f"-Xmx{xmx}",
            f"-Dgraphbench.real.jdbc.jar={jdbc_path}",
            f"-Dgraphbench.statement.timeout={timeout_s}",
            "-cp", cp,
            "GraphBenchOntopBridge",
            str(props_path), str(obda_path),
        ]
        t0 = time.perf_counter()
        self._stderr_lines = []
        self._proc = subprocess.Popen(
            cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, bufsize=1,
        )

        def _drain_err():
            assert self._proc and self._proc.stderr
            for ln in self._proc.stderr:
                text = ln.rstrip("\r\n")
                self._stderr_lines.append(text)
                sys.stdout.write(f"[ontop-bridge] {text}\n")
            sys.stdout.flush()

        self._stderr_thread = threading.Thread(target=_drain_err, daemon=True)
        self._stderr_thread.start()
        ready_line = self._read_bridge_json()
        info = json.loads(ready_line)
        if not info.get("ready"):
            if self._stderr_thread:
                self._stderr_thread.join(timeout=2)
            sys.stdout.flush()
            err_msg = info.get("error") or ""
            full_err = "\n".join(self._stderr_lines)
            raise RuntimeError(f"Ontop startup failed: {err_msg}\n--- bridge stderr ---\n{full_err}")
        return {"load_ms": self.now_ms(t0), "ontop_init_ms": info.get("setup_ms")}

    def _read_bridge_json(self) -> str:
        assert self._proc and self._proc.stdout
        prefix = "__GB_JSON__"
        while True:
            ln = self._proc.stdout.readline()
            if not ln:
                rc = self._proc.wait()
                if self._stderr_thread:
                    self._stderr_thread.join(timeout=2)
                sys.stdout.flush()
                full_err = "\n".join(self._stderr_lines)
                raise RuntimeError(
                    f"Ontop bridge exited unexpectedly (rc={rc}):\n{full_err}"
                )
            if ln.startswith(prefix):
                return ln[len(prefix):]
            text = ln.rstrip("\r\n")
            self._stderr_lines.append(text)
            sys.stdout.write(f"[ontop-bridge] {text}\n")

    def run(self, query: dict) -> RunResult:
        if self._proc is None or self._proc.poll() is not None:
            raise RuntimeError("Ontop JVM bridge is not running")
        assert self._proc.stdin and self._proc.stdout
        payload = base64.b64encode(query["sparql"].encode("utf-8")).decode("ascii")
        t0 = time.perf_counter()
        self._proc.stdin.write(payload + "\n")
        self._proc.stdin.flush()
        resp_line = self._read_bridge_json()
        resp = json.loads(resp_line)
        e2e_ms = self.now_ms(t0)
        st = resp.get("status")
        if st == "unsupported":
            sys.stdout.flush()
            raise Unsupported(resp.get("error", "unsupported SPARQL construct"))
        if st == "translate_error":
            sys.stdout.flush()
            raise TranslateError(resp.get("error", "SPARQL translation failed"))
        if st != "ok":
            sys.stdout.flush()
            raise RuntimeError(resp.get("error", "Ontop query execution failed"))
        sql = resp.get("sql", "")
        extra = {
            "sql_chars": resp.get("sql_chars", len(sql)),
            "exec_ms": resp.get("exec_ms"),
            "statements": 1,
        }
        if os.environ.get("GRAPHBENCH_LOG_SQL") == "1":
            extra["sql"] = sql
        return RunResult(
            rows=resp["rows"],
            e2e_ms=e2e_ms,
            translate_ms=resp.get("translate_ms"),
            extra=extra,
        )

    def teardown(self) -> None:
        if self._proc is not None:
            try:
                if self._proc.stdin:
                    self._proc.stdin.close()
                self._proc.wait(timeout=10)
            except Exception:
                self._proc.kill()
            self._proc = None
        if self._stderr_thread is not None:
            self._stderr_thread.join(timeout=2)
            self._stderr_thread = None
        sys.stdout.flush()
        if self._tmpdir is not None:
            self._tmpdir.cleanup()
            self._tmpdir = None
