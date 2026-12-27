package nu.necessary.frakt.background;

import android.content.Context;

import androidx.work.BackoffPolicy;
import androidx.work.Constraints;
import androidx.work.Data;
import androidx.work.ExistingWorkPolicy;
import androidx.work.NetworkType;
import androidx.work.OneTimeWorkRequest;
import androidx.work.WorkInfo;
import androidx.work.WorkManager;

import java.io.File;
import java.util.concurrent.TimeUnit;

import org.json.JSONException;
import org.json.JSONObject;

/**
 * What frakt calls through JNI. Job state lives in {@link JobFiles}, which
 * the worker writes and frakt reads, not in this process.
 */
public final class FraktBackground {
    static final String KEY_IDENTIFIER = "identifier";
    static final String KEY_JOB = "job";
    static final String KEY_URL = "url";
    static final String KEY_HEADERS = "headers";
    static final String KEY_DESTINATION = "destination";
    private static final String KEY_UNMETERED = "unmetered";

    private FraktBackground() {}

    /** The directory holding the job files for {@code identifier}. */
    public static String directory(Context context, String identifier) {
        return jobDirectory(context, identifier).getAbsolutePath();
    }

    static File jobDirectory(Context context, String identifier) {
        File directory = new File(
            new File(context.getFilesDir(), "frakt-background"), JobFiles.hex(identifier));
        directory.mkdirs();
        return directory;
    }

    static String workName(String identifier, String job) {
        return "frakt-background:" + identifier + ":" + job;
    }

    /**
     * Enqueue {@code job}. {@code headers} is a JSON array of [name, value]
     * pairs. An {@code unmetered} job runs only while the device is on an
     * unmetered network. Returns null, or why the job could not be enqueued.
     */
    public static String enqueue(
        Context context,
        String identifier,
        String job,
        String url,
        String headers,
        String destination,
        boolean unmetered
    ) {
        try {
            JobFiles files = new JobFiles(jobDirectory(context, identifier), job);
            JSONObject status = new JSONObject();
            status.put("id", job);
            status.put("url", url);
            if (destination != null) {
                status.put("destination", destination);
            }
            status.put("state", "waiting");
            status.put("downloaded", files.part.exists() ? files.part.length() : 0);
            status.put("total", -1);
            files.writeStatus(status);

            JSONObject request = new JSONObject();
            request.put(KEY_URL, url);
            request.put(KEY_HEADERS, headers);
            request.put(KEY_DESTINATION, destination);
            request.put(KEY_UNMETERED, unmetered);
            files.writeRequest(request);
            // KEEP leaves a pending job alone; a finished or failed one is
            // replaced, which is how a failed job is resumed.
            WorkManager.getInstance(context)
                .enqueueUniqueWork(workName(identifier, job), ExistingWorkPolicy.KEEP,
                    work(identifier, job, request).build())
                .getResult()
                .get();
            return null;
        } catch (Exception e) {
            return e.toString();
        }
    }

    /** The work that carries out {@code request}. */
    private static OneTimeWorkRequest.Builder work(
        String identifier,
        String job,
        JSONObject request
    ) throws JSONException {
        Data.Builder input = new Data.Builder()
            .putString(KEY_IDENTIFIER, identifier)
            .putString(KEY_JOB, job)
            .putString(KEY_URL, request.getString(KEY_URL))
            .putString(KEY_HEADERS, request.getString(KEY_HEADERS));
        if (!request.isNull(KEY_DESTINATION)) {
            input.putString(KEY_DESTINATION, request.getString(KEY_DESTINATION));
        }
        return new OneTimeWorkRequest.Builder(FraktDownloadWorker.class)
            .setInputData(input.build())
            .setConstraints(new Constraints.Builder()
                .setRequiredNetworkType(request.getBoolean(KEY_UNMETERED)
                    ? NetworkType.UNMETERED
                    : NetworkType.CONNECTED)
                .build())
            .setBackoffCriteria(BackoffPolicy.EXPONENTIAL, 10, TimeUnit.SECONDS)
            .addTag("frakt-background:" + identifier);
    }

    /**
     * Let {@code job} use any network, if it is pending and may not. It
     * stays the same work, so a worker it already has goes on undisturbed
     * and never meets a second one writing the same partial file. Returns
     * null or an error.
     */
    public static String allowAnyNetwork(Context context, String identifier, String job) {
        try {
            JobFiles files = new JobFiles(jobDirectory(context, identifier), job);
            JSONObject request = files.readRequest();
            if (request == null || !request.getBoolean(KEY_UNMETERED)) {
                return null;
            }
            request.put(KEY_UNMETERED, false);
            WorkManager manager = WorkManager.getInstance(context);
            for (WorkInfo info
                : manager.getWorkInfosForUniqueWork(workName(identifier, job)).get()) {
                if (!info.getState().isFinished()) {
                    manager.updateWork(work(identifier, job, request).setId(info.getId()).build())
                        .get();
                }
            }
            files.writeRequest(request);
            return null;
        } catch (Exception e) {
            return e.toString();
        }
    }

    /** Cancel {@code job} and delete its files. Returns null or an error. */
    public static String cancel(Context context, String identifier, String job) {
        try {
            WorkManager.getInstance(context)
                .cancelUniqueWork(workName(identifier, job))
                .getResult()
                .get();
            FraktDownloadWorker.deleteWhenIdle(
                new JobFiles(jobDirectory(context, identifier), job));
            return null;
        } catch (Exception e) {
            return e.toString();
        }
    }
}
