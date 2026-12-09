package com.jobscheduler.worker.handler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jobscheduler.core.Json;
import com.jobscheduler.worker.runtime.JobContext;
import org.springframework.stereotype.Component;

import java.awt.Graphics2D;
import java.awt.RenderingHints;
import java.awt.image.BufferedImage;
import java.awt.image.DataBufferInt;
import java.util.SplittableRandom;
import java.util.zip.CRC32;

/**
 * CPU-bound handler: renders a deterministic synthetic image and downsizes it with progressive
 * bilinear halving (the usual way to get a good quality thumbnail with Java2D). The output CRC
 * depends only on the payload, so a retried attempt produces the same result.
 * <pre>{ "width": 4096, "height": 4096, "targetWidth": 256, "targetHeight": 256, "seed": 42 }</pre>
 */
@Component
public class ImageResizeHandler implements JobHandler {

    private static final int MAX_SIDE = 8192;

    @Override
    public String type() {
        return "image-resize";
    }

    @Override
    public JsonNode handle(JobContext ctx) {
        JsonNode p = ctx.payload();
        int width = p.path("width").asInt(2048);
        int height = p.path("height").asInt(2048);
        int targetW = p.path("targetWidth").asInt(256);
        int targetH = p.path("targetHeight").asInt(256);
        long seed = p.path("seed").asLong(1);
        if (width < 1 || height < 1 || width > MAX_SIDE || height > MAX_SIDE
                || targetW < 1 || targetH < 1 || targetW > width || targetH > height) {
            throw new NonRetryableJobException("invalid dimensions: " + width + "x" + height + " -> " + targetW + "x" + targetH);
        }

        long started = System.nanoTime();
        BufferedImage img = synthesize(width, height, seed);
        int passes = 0;
        while (img.getWidth() != targetW || img.getHeight() != targetH) {
            ctx.checkCancelled();
            int nextW = Math.max(targetW, img.getWidth() / 2);
            int nextH = Math.max(targetH, img.getHeight() / 2);
            img = scale(img, nextW, nextH);
            passes++;
        }

        CRC32 crc = new CRC32();
        for (int px : ((DataBufferInt) img.getRaster().getDataBuffer()).getData()) {
            crc.update(px >>> 16);
            crc.update(px >>> 8);
            crc.update(px);
        }
        ObjectNode out = Json.MAPPER.createObjectNode();
        out.put("sourceWidth", width);
        out.put("sourceHeight", height);
        out.put("width", img.getWidth());
        out.put("height", img.getHeight());
        out.put("passes", passes);
        out.put("crc32", Long.toHexString(crc.getValue()));
        out.put("computeMs", (System.nanoTime() - started) / 1_000_000);
        return out;
    }

    static BufferedImage synthesize(int w, int h, long seed) {
        BufferedImage img = new BufferedImage(w, h, BufferedImage.TYPE_INT_RGB);
        int[] data = ((DataBufferInt) img.getRaster().getDataBuffer()).getData();
        SplittableRandom rnd = new SplittableRandom(seed);
        int fx = 1 + rnd.nextInt(7);
        int fy = 1 + rnd.nextInt(7);
        for (int y = 0; y < h; y++) {
            for (int x = 0; x < w; x++) {
                int r = (x * 255 / w) ^ (y * fx & 0xFF);
                int g = (y * 255 / h) ^ (x * fy & 0xFF);
                int b = ((x + y) * 255 / (w + h) + rnd.nextInt(32)) & 0xFF;
                data[y * w + x] = (r & 0xFF) << 16 | (g & 0xFF) << 8 | b;
            }
        }
        return img;
    }

    static BufferedImage scale(BufferedImage src, int w, int h) {
        BufferedImage dst = new BufferedImage(w, h, BufferedImage.TYPE_INT_RGB);
        Graphics2D g = dst.createGraphics();
        try {
            g.setRenderingHint(RenderingHints.KEY_INTERPOLATION, RenderingHints.VALUE_INTERPOLATION_BILINEAR);
            g.setRenderingHint(RenderingHints.KEY_RENDERING, RenderingHints.VALUE_RENDER_QUALITY);
            g.drawImage(src, 0, 0, w, h, null);
        } finally {
            g.dispose();
        }
        return dst;
    }
}
