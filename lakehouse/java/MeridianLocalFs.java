package org.meridian.spark;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.DelegateToFileSystem;
import com.globalmentor.apache.hadoop.fs.BareLocalFileSystem;

/** Exposes the Java local filesystem to Hadoop FileContext as well as FileSystem.
 * Local synthetic Windows runs only; Windows ACLs are enforced by the Java APIs.
 */
public final class MeridianLocalFs extends DelegateToFileSystem {
    public MeridianLocalFs(URI uri, Configuration conf) throws IOException, URISyntaxException {
        super(uri, new BareLocalFileSystem(), conf, "file", false);
    }
    @Override public int getUriDefaultPort() { return -1; }
}
