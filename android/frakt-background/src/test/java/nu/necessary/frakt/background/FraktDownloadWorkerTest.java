package nu.necessary.frakt.background;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import android.Manifest;
import android.app.Application;
import android.content.ComponentName;
import android.content.Context;
import android.content.pm.PackageManager;
import android.content.pm.ServiceInfo;
import android.os.Build;

import androidx.annotation.NonNull;
import androidx.test.core.app.ApplicationProvider;
import androidx.work.Data;
import androidx.work.ForegroundInfo;
import androidx.work.ForegroundUpdater;
import androidx.work.ListenableWorker;
import androidx.work.WorkInfo;
import androidx.work.testing.TestWorkerBuilder;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.robolectric.RobolectricTestRunner;
import org.robolectric.Shadows;
import org.robolectric.annotation.Config;
import org.robolectric.shadows.ShadowApplication;
import org.robolectric.shadows.ShadowPackageManager;
import org.robolectric.util.ReflectionHelpers;

@RunWith(RobolectricTestRunner.class)
@Config(sdk = 28)
public final class FraktDownloadWorkerTest {
    private static final String FOREGROUND_SERVICE =
        "androidx.work.impl.foreground.SystemForegroundService";
    private static final String IDENTIFIER = "test-id";

    private Application context;
    private ExecutorService executor;

    @Before
    public void setUp() {
        context = ApplicationProvider.getApplicationContext();
        executor = Executors.newCachedThreadPool();
    }

    @After
    public void tearDown() {
        executor.shutdownNow();
    }

    @Test
    @Config(sdk = 28)
    public void skipsForegroundServiceWhenRemovedFromManifestApi28() throws Exception {
        removeForegroundService();
        assertFalse(FraktDownloadWorker.hasForegroundService(context));

        byte[] payload = makeBytes(8192, 1);
        AtomicInteger foregroundCalls = new AtomicInteger();
        try (ServerSocket server = loopbackServer()) {
            Future<?> served = executor.submit(() -> serveOnce(server, payload, "\"etag-1\""));
            JobFiles files = initJob("fg-removed-28", urlFor(server));
            FraktDownloadWorker worker = buildWorker("fg-removed-28", urlFor(server), foregroundCalls);

            ListenableWorker.Result result = worker.doWork();
            served.get(5, TimeUnit.SECONDS);

            assertEquals(ListenableWorker.Result.success(), result);
            assertEquals(0, foregroundCalls.get());
            assertArrayEquals(payload, readFile(files.done));
        }
    }

    @Test
    @Config(sdk = 34)
    public void skipsForegroundServiceWhenRemovedFromManifestApi34() throws Exception {
        removeForegroundService();
        assertFalse(FraktDownloadWorker.hasForegroundService(context));

        byte[] payload = makeBytes(4096, 2);
        AtomicInteger foregroundCalls = new AtomicInteger();
        try (ServerSocket server = loopbackServer()) {
            Future<?> served = executor.submit(() -> serveOnce(server, payload, "\"etag-2\""));
            JobFiles files = initJob("fg-removed-34", urlFor(server));
            FraktDownloadWorker worker = buildWorker("fg-removed-34", urlFor(server), foregroundCalls);

            ListenableWorker.Result result = worker.doWork();
            served.get(5, TimeUnit.SECONDS);

            assertEquals(ListenableWorker.Result.success(), result);
            assertEquals(0, foregroundCalls.get());
            assertArrayEquals(payload, readFile(files.done));
        }
    }

    @Test
    @Config(sdk = 28)
    public void skipsForegroundServiceWhenDisabled() {
        configureForegroundService(true, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC, true, true);
        context.getPackageManager().setComponentEnabledSetting(
            foregroundComponent(),
            PackageManager.COMPONENT_ENABLED_STATE_DISABLED,
            PackageManager.DONT_KILL_APP);
        assertFalse(FraktDownloadWorker.hasForegroundService(context));
    }

    @Test
    @Config(sdk = 28)
    public void skipsForegroundServiceWhenPermissionMissingApi28() {
        configureForegroundService(true, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC, false, false);
        assertFalse(FraktDownloadWorker.hasForegroundService(context));
    }

    @Test
    @Config(sdk = 34)
    public void skipsForegroundServiceWhenDataSyncTypeOrPermissionMissingApi34() {
        context.getApplicationInfo().targetSdkVersion = 34;

        configureForegroundService(true, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC, true, false);
        assertFalse(FraktDownloadWorker.hasForegroundService(context));

        configureForegroundService(true, ServiceInfo.FOREGROUND_SERVICE_TYPE_NONE, true, true);
        assertFalse(FraktDownloadWorker.hasForegroundService(context));
    }

    @Test
    @Config(sdk = 28)
    public void startsForegroundServiceWhenDeclaredAndPermittedApi28() throws Exception {
        configureForegroundService(true, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC, true, false);
        assertTrue(FraktDownloadWorker.hasForegroundService(context));

        byte[] payload = makeBytes(4096, 3);
        AtomicInteger foregroundCalls = new AtomicInteger();
        try (ServerSocket server = loopbackServer()) {
            Future<?> served = executor.submit(() -> serveOnce(server, payload, "\"etag-3\""));
            JobFiles files = initJob("fg-present-28", urlFor(server));
            FraktDownloadWorker worker = buildWorker("fg-present-28", urlFor(server), foregroundCalls);

            ListenableWorker.Result result = worker.doWork();
            served.get(5, TimeUnit.SECONDS);

            assertEquals(ListenableWorker.Result.success(), result);
            assertEquals(1, foregroundCalls.get());
            assertArrayEquals(payload, readFile(files.done));
        }
    }

    @Test
    @Config(sdk = 34)
    public void startsForegroundServiceWhenDeclaredAndPermittedApi34() throws Exception {
        context.getApplicationInfo().targetSdkVersion = 34;
        configureForegroundService(true, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC, true, true);
        assertTrue(FraktDownloadWorker.hasForegroundService(context));

        byte[] payload = makeBytes(4096, 4);
        AtomicInteger foregroundCalls = new AtomicInteger();
        try (ServerSocket server = loopbackServer()) {
            Future<?> served = executor.submit(() -> serveOnce(server, payload, "\"etag-4\""));
            JobFiles files = initJob("fg-present-34", urlFor(server));
            FraktDownloadWorker worker = buildWorker("fg-present-34", urlFor(server), foregroundCalls);

            ListenableWorker.Result result = worker.doWork();
            served.get(5, TimeUnit.SECONDS);

            assertEquals(ListenableWorker.Result.success(), result);
            assertEquals(1, foregroundCalls.get());
            assertArrayEquals(payload, readFile(files.done));
        }
    }

    @Test
    @Config(sdk = 28)
    public void stopClosesStalledBodyReadImmediately() throws Exception {
        removeForegroundService();
        // Omit Content-Length on the stalled response so OpenJDK's MeteredStream
        // (which locks close() against a blocked read()) is not used in JVM tests;
        // Android's OkHttp-backed HttpURLConnectionImpl cancels the raw socket
        // directly on disconnect() regardless of Content-Length.
        byte[] firstChunk = makeBytes(64 * 1024, 5);
        CountDownLatch chunkSent = new CountDownLatch(1);
        CountDownLatch clientClosed = new CountDownLatch(1);
        CountDownLatch releaseServer = new CountDownLatch(1);

        try (ServerSocket server = loopbackServer()) {
            Future<?> serverTask = executor.submit(() -> {
                try (Socket socket = server.accept()) {
                    readHeaders(socket.getInputStream());
                    OutputStream out = socket.getOutputStream();
                    String headers = "HTTP/1.1 200 OK\r\n"
                        + "ETag: \"stalled-1\"\r\n"
                        + "Connection: close\r\n\r\n";
                    out.write(headers.getBytes(StandardCharsets.US_ASCII));
                    out.write(firstChunk);
                    out.flush();
                    chunkSent.countDown();
                    // Wait for the client to close its side (EOF on socket read).
                    socket.setSoTimeout(5000);
                    if (socket.getInputStream().read() == -1) {
                        clientClosed.countDown();
                    }
                    releaseServer.await(5, TimeUnit.SECONDS);
                } catch (IOException e) {
                    clientClosed.countDown();
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });

            String url = urlFor(server);
            JobFiles files = initJob("stalled-body", url);
            FraktDownloadWorker worker = buildWorker("stalled-body", url, new AtomicInteger());

            Future<ListenableWorker.Result> work = executor.submit(worker::doWork);
            assertTrue("server should send initial chunk", chunkSent.await(5, TimeUnit.SECONDS));
            waitUntil(() -> files.part.exists() && files.part.length() == firstChunk.length, 5000);

            long stopTime = System.nanoTime();
            worker.stop(WorkInfo.STOP_REASON_CONSTRAINT_CONNECTIVITY);

            ListenableWorker.Result result = work.get(3, TimeUnit.SECONDS);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopTime);
            assertEquals(ListenableWorker.Result.retry(), result);
            assertTrue("doWork should exit promptly after stop(), took " + elapsedMs + "ms",
                elapsedMs < 3000);
            assertTrue("client should close TCP connection on stop()",
                clientClosed.await(3, TimeUnit.SECONDS));
            assertArrayEquals(firstChunk, readFile(files.part));
            assertNotNull(files.readResume());
            assertEquals("running", files.readStatus().getString("state"));
            assertFalse(files.done.exists());

            releaseServer.countDown();
            serverTask.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @Config(sdk = 28)
    public void stopClosesStalledHeaderReadImmediately() throws Exception {
        removeForegroundService();
        CountDownLatch requestReceived = new CountDownLatch(1);
        CountDownLatch releaseServer = new CountDownLatch(1);

        try (ServerSocket server = loopbackServer()) {
            Future<?> serverTask = executor.submit(() -> {
                try (Socket socket = server.accept()) {
                    readHeaders(socket.getInputStream());
                    requestReceived.countDown();
                    releaseServer.await(5, TimeUnit.SECONDS);
                } catch (IOException | InterruptedException ignored) {
                }
            });

            String url = urlFor(server);
            JobFiles files = initJob("stalled-headers", url);
            FraktDownloadWorker worker = buildWorker("stalled-headers", url, new AtomicInteger());

            Future<ListenableWorker.Result> work = executor.submit(worker::doWork);
            assertTrue(requestReceived.await(5, TimeUnit.SECONDS));

            long stopTime = System.nanoTime();
            worker.stop(WorkInfo.STOP_REASON_CONSTRAINT_CONNECTIVITY);

            ListenableWorker.Result result = work.get(3, TimeUnit.SECONDS);
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopTime);
            assertEquals(ListenableWorker.Result.retry(), result);
            assertTrue("doWork should exit promptly while waiting for headers, took " + elapsedMs + "ms",
                elapsedMs < 3000);
            assertEquals("waiting", files.readStatus().getString("state"));
            assertFalse(files.part.exists());

            releaseServer.countDown();
            serverTask.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @Config(sdk = 28)
    public void stopHaltsContinuousStreamingDownloadPromptly() throws Exception {
        removeForegroundService();
        int totalLength = 8 * 1024 * 1024;
        byte[] chunk = makeBytes(16 * 1024, 6);
        AtomicBoolean serverStoppedByClient = new AtomicBoolean(false);

        try (ServerSocket server = loopbackServer()) {
            Future<?> serverTask = executor.submit(() -> {
                try (Socket socket = server.accept()) {
                    readHeaders(socket.getInputStream());
                    OutputStream out = socket.getOutputStream();
                    String headers = "HTTP/1.1 200 OK\r\n"
                        + "Content-Length: " + totalLength + "\r\n"
                        + "ETag: \"stream-1\"\r\n"
                        + "Connection: close\r\n\r\n";
                    out.write(headers.getBytes(StandardCharsets.US_ASCII));
                    int sent = 0;
                    while (sent < totalLength) {
                        out.write(chunk);
                        out.flush();
                        sent += chunk.length;
                        Thread.sleep(10);
                    }
                } catch (IOException e) {
                    serverStoppedByClient.set(true);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });

            String url = urlFor(server);
            JobFiles files = initJob("streaming", url);
            FraktDownloadWorker worker = buildWorker("streaming", url, new AtomicInteger());

            Future<ListenableWorker.Result> work = executor.submit(worker::doWork);
            waitUntil(() -> files.part.exists() && files.part.length() >= 32 * 1024, 5000);

            worker.stop(WorkInfo.STOP_REASON_CONSTRAINT_CONNECTIVITY);
            ListenableWorker.Result result = work.get(3, TimeUnit.SECONDS);
            serverTask.get(5, TimeUnit.SECONDS);

            assertEquals(ListenableWorker.Result.retry(), result);
            assertTrue("server stream should break when worker closes connection",
                serverStoppedByClient.get());
            assertTrue("partial file should have some bytes", files.part.length() >= 32 * 1024);
            assertTrue("worker should stop well before completing 8 MiB",
                files.part.length() < totalLength / 2);
            assertFalse(files.done.exists());
        }
    }

    @Test
    @Config(sdk = 28)
    public void serializesConcurrentWorkersForSameJobAndResumesCleanly() throws Exception {
        removeForegroundService();
        int totalLength = 1024 * 1024;
        byte[] fullPayload = makeBytes(totalLength, 7);
        int firstPartLen = 128 * 1024;
        String etag = "\"serialize-1\"";

        CountDownLatch firstChunkSent = new CountDownLatch(1);
        AtomicBoolean worker1Done = new AtomicBoolean(false);
        AtomicBoolean overlapped = new AtomicBoolean(false);
        AtomicInteger requestCount = new AtomicInteger(0);
        Map<String, String> secondRequestHeaders = new HashMap<>();

        try (ServerSocket server = loopbackServer()) {
            Future<?> serverTask = executor.submit(() -> {
                // Request 1: send first 128 KiB and stall until worker 1 is stopped.
                try (Socket socket1 = server.accept()) {
                    requestCount.incrementAndGet();
                    readHeaders(socket1.getInputStream());
                    OutputStream out = socket1.getOutputStream();
                    String headers = "HTTP/1.1 200 OK\r\n"
                        + "ETag: " + etag + "\r\n"
                        + "Connection: close\r\n\r\n";
                    out.write(headers.getBytes(StandardCharsets.US_ASCII));
                    out.write(fullPayload, 0, firstPartLen);
                    out.flush();
                    firstChunkSent.countDown();
                    socket1.setSoTimeout(5000);
                    while (socket1.getInputStream().read() != -1) {
                        // wait for disconnect
                    }
                } catch (IOException ignored) {
                }

                // Request 2: must arrive only after worker 1 exits; serve remaining bytes via 206.
                try (Socket socket2 = server.accept()) {
                    if (!worker1Done.get()) {
                        overlapped.set(true);
                    }
                    requestCount.incrementAndGet();
                    Map<String, String> reqHeaders = readHeaders(socket2.getInputStream());
                    secondRequestHeaders.putAll(reqHeaders);
                    String range = reqHeaders.get("range");
                    long start = 0;
                    if (range != null && range.startsWith("bytes=") && range.endsWith("-")) {
                        start = Long.parseLong(range.substring(6, range.length() - 1));
                    }
                    int remaining = totalLength - (int) start;
                    OutputStream out = socket2.getOutputStream();
                    String resp = "HTTP/1.1 206 Partial Content\r\n"
                        + "Content-Range: bytes " + start + "-" + (totalLength - 1) + "/" + totalLength + "\r\n"
                        + "Content-Length: " + remaining + "\r\n"
                        + "ETag: " + etag + "\r\n"
                        + "Connection: close\r\n\r\n";
                    out.write(resp.getBytes(StandardCharsets.US_ASCII));
                    out.write(fullPayload, (int) start, remaining);
                    out.flush();
                } catch (IOException ignored) {
                }
            });

            String url = urlFor(server);
            JobFiles files = initJob("serialized-job", url);
            FraktDownloadWorker worker1 = buildWorker("serialized-job", url, new AtomicInteger());
            FraktDownloadWorker worker2 = buildWorker("serialized-job", url, new AtomicInteger());

            Future<ListenableWorker.Result> work1 = executor.submit(() -> {
                try {
                    return worker1.doWork();
                } finally {
                    worker1Done.set(true);
                }
            });
            assertTrue(firstChunkSent.await(5, TimeUnit.SECONDS));
            waitUntil(() -> files.part.exists() && files.part.length() == firstPartLen, 5000);

            // Launch worker 2 for the same job while worker 1 is still active.
            Future<ListenableWorker.Result> work2 = executor.submit(worker2::doWork);
            // Give worker 2 time to reach the per-job lock; it must NOT open a second connection.
            Thread.sleep(200);
            assertEquals("worker 2 must wait on per-job lock before connecting", 1, requestCount.get());

            worker1.stop(WorkInfo.STOP_REASON_CONSTRAINT_CONNECTIVITY);
            assertEquals(ListenableWorker.Result.retry(), work1.get(3, TimeUnit.SECONDS));
            assertEquals(ListenableWorker.Result.success(), work2.get(5, TimeUnit.SECONDS));
            serverTask.get(5, TimeUnit.SECONDS);

            assertFalse("worker 2 must not run while worker 1 holds the job lock", overlapped.get());
            assertEquals(2, requestCount.get());
            assertEquals("bytes=" + firstPartLen + "-", secondRequestHeaders.get("range"));
            assertEquals(etag, secondRequestHeaders.get("if-range"));
            assertArrayEquals(fullPayload, readFile(files.done));
            assertEquals("succeeded", files.readStatus().getString("state"));
        }
    }

    @Test
    @Config(sdk = 28)
    public void secondWorkerReturnsSuccessIfFirstWorkerAlreadyFinished() throws Exception {
        removeForegroundService();
        byte[] payload = makeBytes(32 * 1024, 8);
        CountDownLatch requestStarted = new CountDownLatch(1);
        CountDownLatch allowFinish = new CountDownLatch(1);
        AtomicInteger requestCount = new AtomicInteger(0);

        try (ServerSocket server = loopbackServer()) {
            Future<?> serverTask = executor.submit(() -> {
                try (Socket socket = server.accept()) {
                    requestCount.incrementAndGet();
                    readHeaders(socket.getInputStream());
                    requestStarted.countDown();
                    allowFinish.await(5, TimeUnit.SECONDS);
                    OutputStream out = socket.getOutputStream();
                    String headers = "HTTP/1.1 200 OK\r\n"
                        + "Content-Length: " + payload.length + "\r\n"
                        + "ETag: \"done-1\"\r\n"
                        + "Connection: close\r\n\r\n";
                    out.write(headers.getBytes(StandardCharsets.US_ASCII));
                    out.write(payload);
                    out.flush();
                } catch (IOException | InterruptedException ignored) {
                }
            });

            String url = urlFor(server);
            JobFiles files = initJob("already-done", url);
            FraktDownloadWorker worker1 = buildWorker("already-done", url, new AtomicInteger());
            FraktDownloadWorker worker2 = buildWorker("already-done", url, new AtomicInteger());

            Future<ListenableWorker.Result> work1 = executor.submit(worker1::doWork);
            assertTrue(requestStarted.await(5, TimeUnit.SECONDS));

            // Start worker 2 while worker 1 is still downloading; it queues on the lock.
            Future<ListenableWorker.Result> work2 = executor.submit(worker2::doWork);
            Thread.sleep(150);

            allowFinish.countDown();
            assertEquals(ListenableWorker.Result.success(), work1.get(5, TimeUnit.SECONDS));
            assertEquals(ListenableWorker.Result.success(), work2.get(5, TimeUnit.SECONDS));
            serverTask.get(5, TimeUnit.SECONDS);

            assertEquals("worker 2 must not re-download an already succeeded job", 1, requestCount.get());
            assertArrayEquals(payload, readFile(files.done));
            assertEquals("succeeded", files.readStatus().getString("state"));
        }
    }

    @Test
    @Config(sdk = 28)
    public void differentJobsDownloadConcurrently() throws Exception {
        removeForegroundService();
        byte[] payloadA = makeBytes(16 * 1024, 9);
        byte[] payloadB = makeBytes(16 * 1024, 10);
        CountDownLatch jobAStarted = new CountDownLatch(1);
        CountDownLatch releaseJobA = new CountDownLatch(1);

        try (ServerSocket serverA = loopbackServer(); ServerSocket serverB = loopbackServer()) {
            Future<?> taskA = executor.submit(() -> {
                try (Socket socket = serverA.accept()) {
                    readHeaders(socket.getInputStream());
                    jobAStarted.countDown();
                    releaseJobA.await(5, TimeUnit.SECONDS);
                    writeOkResponse(socket.getOutputStream(), payloadA, "\"job-a\"");
                } catch (IOException | InterruptedException ignored) {
                }
            });
            Future<?> taskB = executor.submit(() -> serveOnce(serverB, payloadB, "\"job-b\""));

            JobFiles filesA = initJob("job-a", urlFor(serverA));
            JobFiles filesB = initJob("job-b", urlFor(serverB));
            FraktDownloadWorker workerA = buildWorker("job-a", urlFor(serverA), new AtomicInteger());
            FraktDownloadWorker workerB = buildWorker("job-b", urlFor(serverB), new AtomicInteger());

            Future<ListenableWorker.Result> workA = executor.submit(workerA::doWork);
            assertTrue(jobAStarted.await(5, TimeUnit.SECONDS));

            // Job B must complete without waiting for Job A.
            assertEquals(ListenableWorker.Result.success(), workerB.doWork());
            assertArrayEquals(payloadB, readFile(filesB.done));

            releaseJobA.countDown();
            assertEquals(ListenableWorker.Result.success(), workA.get(5, TimeUnit.SECONDS));
            assertArrayEquals(payloadA, readFile(filesA.done));
            taskA.get(5, TimeUnit.SECONDS);
            taskB.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @Config(sdk = 28)
    public void deleteWhenIdleWaitsForStoppedWorkerAndLeavesNoFiles() throws Exception {
        removeForegroundService();
        byte[] firstChunk = makeBytes(64 * 1024, 11);
        CountDownLatch chunkSent = new CountDownLatch(1);

        try (ServerSocket server = loopbackServer()) {
            Future<?> serverTask = executor.submit(() -> {
                try (Socket socket = server.accept()) {
                    readHeaders(socket.getInputStream());
                    OutputStream out = socket.getOutputStream();
                    String headers = "HTTP/1.1 200 OK\r\n"
                        + "ETag: \"cancel-1\"\r\n"
                        + "Connection: close\r\n\r\n";
                    out.write(headers.getBytes(StandardCharsets.US_ASCII));
                    out.write(firstChunk);
                    out.flush();
                    chunkSent.countDown();
                    socket.setSoTimeout(5000);
                    while (socket.getInputStream().read() != -1) {
                        // wait for disconnect
                    }
                } catch (IOException ignored) {
                }
            });

            String url = urlFor(server);
            JobFiles files = initJob("cancel-me", url);
            FraktDownloadWorker worker = buildWorker("cancel-me", url, new AtomicInteger());

            Future<ListenableWorker.Result> work = executor.submit(worker::doWork);
            assertTrue(chunkSent.await(5, TimeUnit.SECONDS));
            waitUntil(() -> files.part.exists() && files.part.length() == firstChunk.length, 5000);

            worker.stop(WorkInfo.STOP_REASON_CANCELLED_BY_APP);
            FraktDownloadWorker.deleteWhenIdle(files);

            assertEquals(ListenableWorker.Result.retry(), work.get(3, TimeUnit.SECONDS));
            serverTask.get(5, TimeUnit.SECONDS);

            assertNull(files.readStatus());
            assertFalse(files.status.exists());
            assertFalse(files.part.exists());
            assertFalse(files.resume.exists());
            assertFalse(files.done.exists());
            assertFalse(files.request.exists());
        }
    }

    private ComponentName foregroundComponent() {
        return new ComponentName(context, FOREGROUND_SERVICE);
    }

    private void removeForegroundService() {
        ShadowPackageManager pm = Shadows.shadowOf(context.getPackageManager());
        pm.removeService(foregroundComponent());
    }

    private void configureForegroundService(
        boolean enabled,
        int foregroundServiceType,
        boolean grantForegroundService,
        boolean grantDataSync
    ) {
        ShadowPackageManager pm = Shadows.shadowOf(context.getPackageManager());
        ComponentName component = foregroundComponent();
        pm.removeService(component);
        ServiceInfo info = new ServiceInfo();
        info.packageName = context.getPackageName();
        info.name = FOREGROUND_SERVICE;
        info.enabled = enabled;
        if (Build.VERSION.SDK_INT >= 29) {
            ReflectionHelpers.setField(info, "mForegroundServiceType", foregroundServiceType);
        }
        pm.addOrUpdateService(info);
        context.getPackageManager().setComponentEnabledSetting(
            component,
            PackageManager.COMPONENT_ENABLED_STATE_DEFAULT,
            PackageManager.DONT_KILL_APP);

        ShadowApplication app = Shadows.shadowOf(context);
        app.denyPermissions(
            Manifest.permission.FOREGROUND_SERVICE,
            Manifest.permission.FOREGROUND_SERVICE_DATA_SYNC);
        if (grantForegroundService) {
            app.grantPermissions(Manifest.permission.FOREGROUND_SERVICE);
        }
        if (grantDataSync) {
            app.grantPermissions(Manifest.permission.FOREGROUND_SERVICE_DATA_SYNC);
        }
    }

    private JobFiles initJob(String job, String url) throws Exception {
        JobFiles files = new JobFiles(FraktBackground.jobDirectory(context, IDENTIFIER), job);
        files.deleteAll();
        JSONObject status = new JSONObject();
        status.put("id", job);
        status.put("url", url);
        status.put("state", "waiting");
        status.put("downloaded", 0);
        status.put("total", -1);
        files.writeStatus(status);
        return files;
    }

    private FraktDownloadWorker buildWorker(String job, String url, AtomicInteger foregroundCalls) {
        Data input = new Data.Builder()
            .putString(FraktBackground.KEY_IDENTIFIER, IDENTIFIER)
            .putString(FraktBackground.KEY_JOB, job)
            .putString(FraktBackground.KEY_URL, url)
            .putString(FraktBackground.KEY_HEADERS, "[]")
            .build();
        ForegroundUpdater updater = new ForegroundUpdater() {
            @NonNull
            @Override
            public ListenableFuture<Void> setForegroundAsync(
                @NonNull Context ctx,
                @NonNull UUID id,
                @NonNull ForegroundInfo info
            ) {
                foregroundCalls.incrementAndGet();
                return Futures.immediateFuture(null);
            }
        };
        return TestWorkerBuilder.from(context, FraktDownloadWorker.class, executor)
            .setInputData(input)
            .setForegroundUpdater(updater)
            .build();
    }

    private static ServerSocket loopbackServer() throws IOException {
        return new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    }

    private static String urlFor(ServerSocket server) {
        return "http://127.0.0.1:" + server.getLocalPort() + "/file";
    }

    private static void serveOnce(ServerSocket server, byte[] body, String etag) {
        try (Socket socket = server.accept()) {
            readHeaders(socket.getInputStream());
            writeOkResponse(socket.getOutputStream(), body, etag);
        } catch (IOException ignored) {
        }
    }

    private static void writeOkResponse(OutputStream out, byte[] body, String etag) throws IOException {
        String headers = "HTTP/1.1 200 OK\r\n"
            + "Content-Length: " + body.length + "\r\n"
            + "ETag: " + etag + "\r\n"
            + "Connection: close\r\n\r\n";
        out.write(headers.getBytes(StandardCharsets.US_ASCII));
        out.write(body);
        out.flush();
    }

    private static Map<String, String> readHeaders(InputStream in) throws IOException {
        BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.US_ASCII));
        Map<String, String> headers = new HashMap<>();
        String line = reader.readLine();
        while (line != null && !line.isEmpty()) {
            int colon = line.indexOf(':');
            if (colon > 0) {
                headers.put(
                    line.substring(0, colon).trim().toLowerCase(Locale.ROOT),
                    line.substring(colon + 1).trim());
            }
            line = reader.readLine();
        }
        return headers;
    }

    private static byte[] makeBytes(int length, int seed) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) ((i * 31 + seed) & 0xff);
        }
        return data;
    }

    private static byte[] readFile(File file) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (InputStream in = new FileInputStream(file)) {
            byte[] buf = new byte[8192];
            int n;
            while ((n = in.read(buf)) >= 0) {
                out.write(buf, 0, n);
            }
        }
        return out.toByteArray();
    }

    private interface Check {
        boolean ready() throws Exception;
    }

    private static void waitUntil(Check check, long timeoutMs) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (check.ready()) {
                return;
            }
            Thread.sleep(20);
        }
        assertTrue("timed out waiting for condition", check.ready());
    }
}
