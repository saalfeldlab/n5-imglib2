package org.janelia.saalfeldlab.n5.imglib2;

import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import com.google.gson.GsonBuilder;

import org.hamcrest.CoreMatchers;
import org.hamcrest.MatcherAssert;
import org.janelia.saalfeldlab.n5.DataBlock;
import org.janelia.saalfeldlab.n5.DataType;
import org.janelia.saalfeldlab.n5.DatasetAttributes;
import org.janelia.saalfeldlab.n5.FileSystemKeyValueAccess;
import org.janelia.saalfeldlab.n5.GzipCompression;
import org.janelia.saalfeldlab.n5.N5FSWriter;
import org.janelia.saalfeldlab.n5.N5Reader;
import org.janelia.saalfeldlab.n5.N5Writer;
import org.janelia.saalfeldlab.n5.RawCompression;
import org.janelia.saalfeldlab.n5.ShortArrayDataBlock;
import org.janelia.saalfeldlab.n5.zarr.N5ZarrWriter;
import org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3DatasetAttributes;
import org.janelia.saalfeldlab.n5.zarr.v3.ZarrV3KeyValueWriter;
import org.janelia.saalfeldlab.n5.codec.DataCodecInfo;
import org.janelia.saalfeldlab.n5.codec.N5BlockCodecInfo;
import org.janelia.saalfeldlab.n5.codec.RawBlockCodecInfo;
import org.janelia.saalfeldlab.n5.shard.DefaultShardCodecInfo;
import org.janelia.saalfeldlab.n5.shard.ShardIndex.IndexLocation;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

import net.imglib2.Cursor;
import net.imglib2.FinalInterval;
import net.imglib2.Interval;
import net.imglib2.RandomAccessibleInterval;
import net.imglib2.cache.img.CachedCellImg;
import net.imglib2.img.array.ArrayImg;
import net.imglib2.img.array.ArrayImgs;
import net.imglib2.img.array.ArrayRandomAccess;
import net.imglib2.img.basictypeaccess.ShortAccess;
import net.imglib2.img.basictypeaccess.array.ShortArray;
import net.imglib2.img.basictypeaccess.volatiles.VolatileAccess;
import net.imglib2.img.cell.CellGrid;
import net.imglib2.img.cell.CellGrid.CellIntervals;
import net.imglib2.type.numeric.integer.UnsignedShortType;
import net.imglib2.util.Intervals;
import net.imglib2.util.Pair;
import net.imglib2.view.IntervalView;
import net.imglib2.view.Views;

public class N5UtilsTest {

	static private String testDirPath;

	static private String datasetName = "/test/group/dataset";

	static private String shardDatasetName = "/test/group/shardDataset";

	static private long[] dimensions = new long[]{20, 28, 36};

	static private int[] blockSize = new int[]{5, 7, 9};

	static private int[] shardSize = new int[]{10, 14, 18};

	static short[] data;

	static short[] excessData;

	static private N5Writer n5;

	private static final int MAX_NUM_CACHE_ENTRIES = 10;

	private static final String EMPTY_DATASET = "/test/group/empty-dataset";

	private static final int EMPTY_BLOCK_VALUE = 123;

	@BeforeClass
	public static void setUpBeforeClass() throws Exception {

		final File testDir;
		try {
			testDir = Files.createTempDirectory("n5utils-test-").toFile();
			testDir.deleteOnExit();
			testDirPath = testDir.getAbsolutePath();
		} catch (final Exception e) {
			throw new RuntimeException(e);
		}

		if (!(testDir.exists() && testDir.isDirectory()))
			throw new IOException("Could not create test directory for HDF5Utils test.");

		n5 = new N5FSWriter(testDirPath);

		final Random rnd = new Random();

		data = new short[(int)(dimensions[0] * dimensions[1] * dimensions[2])];
		for (int i = 0; i < data.length; ++i)
			data[i] = (short)rnd.nextInt();

		excessData = new short[(int)((dimensions[0] + 2) * (dimensions[1] + 3) * (dimensions[2] + 4))];
		for (int i = 0; i < excessData.length; ++i)
			excessData[i] = (short)rnd.nextInt();

		n5.createDataset(
				EMPTY_DATASET,
				dimensions,
				blockSize,
				N5Utils.dataType(new UnsignedShortType()),
				new GzipCompression());
	}

	@AfterClass
	public static void rampDownAfterClass() throws Exception {

		n5.remove("");
	}

	@Before
	public void setUp() throws Exception {}

	@After
	public void tearDown() throws Exception {}

	@Test
	public void testSaveAndOpen() throws InterruptedException, ExecutionException {

		testSaveAndOpenHelper(
			n5,
			datasetName,
			img -> N5Utils.save(img, n5, datasetName, blockSize, new RawCompression()),
			img -> {
				try {
					N5Utils.saveRegion(img, n5, datasetName);
				} catch (Exception e) {
					fail();
				}
			},
			img -> {
				final ExecutorService exec = Executors.newFixedThreadPool(4);
				try {
					N5Utils.save(img, n5, datasetName, blockSize, new RawCompression(), exec);
					exec.shutdown();
				} catch (Exception e) {
					fail();
				}
			},
			img -> {
				final ExecutorService exec = Executors.newFixedThreadPool(4);
				try {
					N5Utils.saveRegion(img, n5, datasetName, exec);
					exec.shutdown();
				} catch (Exception e) {
					fail();
				}
			}
		);
	}

	public void testSaveAndOpenHelper(
			final N5Reader n5r,
			final String dataset,
			final Consumer<RandomAccessibleInterval<UnsignedShortType>> save,
			final Consumer<RandomAccessibleInterval<UnsignedShortType>> saveRegion,
			final Consumer<RandomAccessibleInterval<UnsignedShortType>> saveParallel,
			final Consumer<RandomAccessibleInterval<UnsignedShortType>> saveRegionParallel) {

		ArrayImg<UnsignedShortType, ShortArray> img = ArrayImgs.unsignedShorts(data, dimensions);
		save.accept(img);
		RandomAccessibleInterval<UnsignedShortType> loaded = N5Utils.open(n5r, dataset);
		for (final Pair<UnsignedShortType, UnsignedShortType> pair : Views
				.flatIterable(Views.interval(Views.pair(img, loaded), img)))
			Assert.assertEquals(pair.getA().getInteger(), pair.getB().getInteger());

		// test save region single thread
		saveRegion.accept(Views.translate(img, dimensions));
		loaded = N5Utils.open(n5r, dataset);
		final long[] expectedPaddedDims = Arrays.stream(dimensions).map(x -> 2 * x).toArray();
		final long[] newDims = Intervals.dimensionsAsLongArray(loaded);
		Assert.assertArrayEquals("saveRegion padded dims", expectedPaddedDims, newDims);

		final IntervalView<UnsignedShortType> loadedSubset = Views.offsetInterval(loaded, dimensions, dimensions);
		for (final Pair<UnsignedShortType, UnsignedShortType> pair : Views
				.flatIterable(Views.interval(Views.pair(img, loadedSubset), img)))
			Assert.assertEquals(pair.getA().getInteger(), pair.getB().getInteger());

		// test multithreaded writing
		saveParallel.accept(img);;

		loaded = N5Utils.open(n5r, dataset);
		for (final Pair<UnsignedShortType, UnsignedShortType> pair : Views
				.flatIterable(Views.interval(Views.pair(img, loaded), img)))
			Assert.assertEquals(pair.getA().getInteger(), pair.getB().getInteger());

		// test save region multi thread
		saveRegionParallel.accept(Views.translate(img, dimensions));

		loaded = N5Utils.open(n5r, dataset);
		final IntervalView<UnsignedShortType> loadedSubsetParallel = Views.offsetInterval(loaded, dimensions, dimensions);
		for (final Pair<UnsignedShortType, UnsignedShortType> pair : Views.flatIterable(Views.interval(Views.pair(img, loadedSubsetParallel), img)))
			Assert.assertEquals(pair.getA().getInteger(), pair.getB().getInteger());
	}

	@Test
	public void testSaveRegionPreservesSurroundingData() {

		assertSaveRegionPadsAndPreserves(n5, "/test/group/saveRegionPreserve");
	}

	@Test
	public void testSaveRegionZarr2() throws IOException {

		final File zarrDir = Files.createTempDirectory("n5utils-zarr-test-").toFile();
		zarrDir.deleteOnExit();

		// an old implementation required that mapN5DatasetAttributes be true,
		// the current implementation should always work
		for (final boolean mapN5DatasetAttributes : new boolean[]{true, false}) {
			final String path = zarrDir.getAbsolutePath() + "/map" + mapN5DatasetAttributes + ".zarr";
			try (final N5Writer zarr = new N5ZarrWriter(
					path, new GsonBuilder(), ".", mapN5DatasetAttributes, false)) {
				assertSaveRegionPadsAndPreserves(zarr, "/saveRegionPreserve");
				zarr.remove();
			}
		}
	}

	@Test
	public void testSaveRegionZarr3() throws IOException {

		final File zarrDir = Files.createTempDirectory("n5utils-zarr3-test-").toFile();
		zarrDir.deleteOnExit();

		// zarr v3 has no n5 attribute mapping to vary
		final String path = zarrDir.getAbsolutePath() + "/v3.zarr";
		try (final N5Writer zarr = new ZarrV3KeyValueWriter(
				new FileSystemKeyValueAccess(), path, new GsonBuilder(), false)) {
			assertSaveRegionPadsAndPreserves(zarr, "/saveRegionPreserve");
			zarr.remove();
		}
	}

	/**
	 * saveRegion into a sharded dataset, where the chunk size differs from the
	 * block (shard) size: first the whole image, then a region that is not
	 * aligned to chunks or shards. Checks that the region holds the new values
	 * and that everything else is untouched, single- and multi-threaded.
	 */
	@Test
	public void testSaveRegionSharded() throws IOException, InterruptedException, ExecutionException {

		final File zarrDir = Files.createTempDirectory("n5utils-zarr3-sharded-test-").toFile();
		zarrDir.deleteOnExit();

		try (final N5Writer zarr = new ZarrV3KeyValueWriter(
				new FileSystemKeyValueAccess(), zarrDir.getAbsolutePath() + "/sharded.zarr", new GsonBuilder(), false)) {

			final ExecutorService exec = Executors.newFixedThreadPool(4);
			try {
				assertSaveRegionSharded(zarr, "/serial", (img, dataset) -> N5Utils.saveRegion(img, zarr, dataset));
				assertSaveRegionSharded(zarr, "/parallel", (img, dataset) -> {
					try {
						N5Utils.saveRegion(img, zarr, dataset, exec);
					} catch (InterruptedException | ExecutionException e) {
						throw new RuntimeException(e);
					}
				});
			} finally {
				exec.shutdown();
			}
			zarr.remove();
		}
	}

	private static void assertSaveRegionSharded(
			final N5Writer writer,
			final String dataset,
			final BiConsumer<RandomAccessibleInterval<UnsignedShortType>, String> saveRegion) {

		// dimensions are {20, 28, 36}, shards {10, 14, 18}, chunks {5, 7, 9}
		writer.createDataset(dataset, ZarrV3DatasetAttributes.builder(dimensions, DataType.UINT16)
				.blockSize(shardSize)
				.chunkSize(blockSize)
				.build());

		// the whole image
		final short[] background = new short[(int)Intervals.numElements(dimensions)];
		for (int i = 0; i < background.length; ++i)
			background[i] = (short)(i % 1000 + 1); // never 0 (the fill value), so lost data is detectable
		final ArrayImg<UnsignedShortType, ShortArray> img = ArrayImgs.unsignedShorts(background, dimensions);
		saveRegion.accept(img, dataset);
		assertRegionSaved(writer, dataset, img, new FinalInterval(dimensions), -1);

		// a region inside the dataset, not aligned to chunks or shards,
		// that spans several of both
		final long[] regionMin = new long[]{3, 5, 8};
		final long[] regionSize = new long[]{13, 16, 20};
		final int regionValue = 1234;
		final ArrayImg<UnsignedShortType, ShortArray> region = ArrayImgs.unsignedShorts(regionSize);
		region.forEach(t -> t.set(regionValue));
		saveRegion.accept(Views.translate(region, regionMin), dataset);
		assertRegionSaved(writer, dataset, img, Intervals.translate(new FinalInterval(regionSize), regionMin), regionValue);
	}

	/**
	 * Asserts that the dataset has the dimensions of {@code img}, holds
	 * {@code regionValue} inside {@code regionInterval}, and {@code img}
	 * everywhere else. A negative {@code regionValue} means the region holds
	 * {@code img} too.
	 */
	private static void assertRegionSaved(
			final N5Reader reader,
			final String dataset,
			final RandomAccessibleInterval<UnsignedShortType> img,
			final Interval regionInterval,
			final int regionValue) {

		final RandomAccessibleInterval<UnsignedShortType> loaded = N5Utils.open(reader, dataset);
		Assert.assertArrayEquals("dimensions", img.dimensionsAsLongArray(), loaded.dimensionsAsLongArray());

		final Cursor<Pair<UnsignedShortType, UnsignedShortType>> c = Views
				.flatIterable(Views.interval(Views.pair(img, loaded), img)).localizingCursor();
		while (c.hasNext()) {
			final Pair<UnsignedShortType, UnsignedShortType> pair = c.next();
			final int expected = regionValue >= 0 && Intervals.contains(regionInterval, c)
					? regionValue
					: pair.getA().get();
			Assert.assertEquals(
					"value at " + Arrays.toString(c.positionAsLongArray()),
					expected,
					pair.getB().get());
		}
	}

	/**
	 * Dimensions that are not multiples of the chunk size {@link #blockSize}, so
	 * each edge shard holds both full and cropped chunks: shard [1, 1, 1] covers
	 * 10..19, 14..27, 18..35, and its chunks are {5, 7, 9} at the low positions
	 * and cropped to {3, 5, 7} at the dataset border.
	 */
	private static final long[] CROPPED_DIMENSIONS = new long[]{18, 26, 34};

	/**
	 * saveBlock into a sharded n5 dataset with {@link #CROPPED_DIMENSIONS}.
	 * <p>
	 * The chunk supplier fills one {@code currentChunkSize} array for every
	 * chunk and creates each DataBlock with it, and a DataBlock keeps the array
	 * it is given. If a chunk's size is read only after the supplier has made
	 * the next chunk, it is the next chunk's size. The n5 block codec reads it
	 * when the shard is written, and stores cropped chunks as they are, so this
	 * checks the size of every chunk read back, and every value.
	 */
	@Test
	@Ignore("Writing sharded data with the n5 format is not supported.")
	public void testSaveBlockShardedChunkSizesN5() throws InterruptedException, ExecutionException {

		assertSaveBlockShardedChunks(n5, "/test/group/shardedChunkSizes",
				shardedDatasetAttributes(CROPPED_DIMENSIONS), true);
	}

	/**
	 * saveBlock into a sharded Zarr v3 dataset with {@link #CROPPED_DIMENSIONS}.
	 * <p>
	 * Zarr pads cropped chunks to the full chunk size, as soon as each chunk is
	 * encoded, and stores no chunk size, so this checks only the values. It
	 * can't catch the shared size array that
	 * {@link #testSaveBlockShardedChunkSizesN5()} checks for.
	 */
	@Test
	public void testSaveBlockShardedChunkSizesZarr3() throws IOException, InterruptedException, ExecutionException {

		final File zarrDir = Files.createTempDirectory("n5utils-zarr3-chunk-sizes-test-").toFile();
		zarrDir.deleteOnExit();

		try (final N5Writer zarr = new ZarrV3KeyValueWriter(
				new FileSystemKeyValueAccess(), zarrDir.getAbsolutePath() + "/chunkSizes.zarr", new GsonBuilder(), false)) {

			assertSaveBlockShardedChunks(zarr, "/chunkSizes",
					ZarrV3DatasetAttributes.builder(CROPPED_DIMENSIONS, DataType.UINT16)
							.blockSize(shardSize)
							.chunkSize(blockSize)
							.build(),
					false);
			zarr.remove();
		}
	}

	/**
	 * Saves an image of size {@link #CROPPED_DIMENSIONS} with saveBlock, once
	 * single- and once multi-threaded, each into a new dataset with
	 * {@code attributes}, and checks every chunk and every value read back.
	 *
	 * @param checkSize
	 *            whether to check the stored size of each chunk; only possible
	 *            for formats that don't pad cropped chunks
	 */
	private static void assertSaveBlockShardedChunks(
			final N5Writer writer,
			final String datasetPrefix,
			final DatasetAttributes attributes,
			final boolean checkSize) throws InterruptedException, ExecutionException {

		final short[] values = new short[(int)Intervals.numElements(CROPPED_DIMENSIONS)];
		for (int i = 0; i < values.length; ++i)
			values[i] = (short)(i % 1000 + 1); // never 0 (the fill value)
		final ArrayImg<UnsignedShortType, ShortArray> img = ArrayImgs.unsignedShorts(values, CROPPED_DIMENSIONS);

		final ExecutorService exec = Executors.newFixedThreadPool(4);
		try {
			for (final boolean parallel : new boolean[]{false, true}) {
				final String dataset = datasetPrefix + "-" + (parallel ? "parallel" : "serial");
				writer.remove(dataset);
				saveBlockSharded(writer, dataset, attributes, img, parallel ? exec : null);
				assertChunks(writer, dataset, attributes, img, checkSize);
				assertRegionSaved(writer, dataset, img, new FinalInterval(CROPPED_DIMENSIONS), -1);
			}
		} finally {
			exec.shutdown();
		}
	}

	private static void saveBlockSharded(
			final N5Writer writer,
			final String dataset,
			final DatasetAttributes attributes,
			final RandomAccessibleInterval<UnsignedShortType> img,
			final ExecutorService exec) throws InterruptedException, ExecutionException {

		writer.createDataset(dataset, attributes);
		if (exec == null)
			N5Utils.saveBlock(img, writer, dataset, attributes);
		else
			N5Utils.saveBlock(img, writer, dataset, attributes, new long[img.numDimensions()], exec);
	}

	/**
	 * Reads every chunk of {@code dataset} and compares it with the matching
	 * interval of {@code img}: its values, and if {@code checkSize}, its size,
	 * which is the interval's size, cropped at the dataset border.
	 */
	private static void assertChunks(
			final N5Reader reader,
			final String dataset,
			final DatasetAttributes attributes,
			final RandomAccessibleInterval<UnsignedShortType> img,
			final boolean checkSize) {

		final int[] chunkSize = attributes.getChunkSize();
		final Cursor<Interval> c = new CellGrid(img.dimensionsAsLongArray(), chunkSize).cellIntervals().cursor();
		final long[] chunkPos = new long[img.numDimensions()];
		while (c.hasNext()) {
			final Interval chunkInterval = c.next();
			c.localize(chunkPos);
			final String where = "chunk " + Arrays.toString(chunkPos);

			final DataBlock<?> chunk = reader.readChunk(dataset, attributes, chunkPos);
			assertNotNull(where, chunk);

			// a zarr chunk is padded to chunkSize, an n5 chunk is not
			final int[] storedSize = chunk.getSize();
			if (checkSize)
				Assert.assertArrayEquals(where + " size", Intervals.dimensionsAsIntArray(chunkInterval), storedSize);

			final short[] stored = (short[])chunk.getData();
			final Cursor<UnsignedShortType> ci = Views.flatIterable(Views.interval(img, chunkInterval)).localizingCursor();
			while (ci.hasNext()) {
				final int expected = ci.next().get();
				// flat index into the stored chunk, which may be larger than the interval
				int i = 0;
				for (int d = storedSize.length - 1; d >= 0; --d)
					i = i * storedSize[d] + (int)(ci.getLongPosition(d) - chunkInterval.min(d));
				Assert.assertEquals(where + " value at " + Arrays.toString(ci.positionAsLongArray()), expected, stored[i] & 0xffff);
			}
		}
	}

	/**
	 * Write a region that starts inside the truncated border blocks of an
	 * existing dataset and extends past its end, then check that the dataset
	 * grew and that the data outside the region survived.
	 */
	private static void assertSaveRegionPadsAndPreserves(final N5Writer writer, final String dataset) {

		// deliberately not multiples of blockSize, so the border blocks are truncated
		final long[] dims = new long[]{18, 26, 34};

		// fill the dataset with a known pattern
		final short[] background = new short[(int)Intervals.numElements(dims)];
		for (int i = 0; i < background.length; ++i)
			background[i] = (short)(i % 1000 + 1); // never 0, so lost data is detectable

		final ArrayImg<UnsignedShortType, ShortArray> img = ArrayImgs.unsignedShorts(background, dims);
		N5Utils.save(img, writer, dataset, blockSize, new RawCompression());

		// a region that is not block aligned, starts inside the truncated border
		// blocks, and extends past the end of the dataset so that it needs padding
		final long[] regionMin = new long[]{16, 23, 31};
		final long[] regionSize = new long[]{8, 9, 10};
		final int regionValue = 1234;
		final ArrayImg<UnsignedShortType, ShortArray> region = ArrayImgs.unsignedShorts(regionSize);
		region.forEach(t -> t.set(regionValue));
		N5Utils.saveRegion(Views.translate(region, regionMin), writer, dataset);

		final RandomAccessibleInterval<UnsignedShortType> loaded = N5Utils.open(writer, dataset);

		// the dataset was padded to hold the region
		final long[] expectedPaddedDims = new long[dims.length];
		Arrays.setAll(expectedPaddedDims, d -> Math.max(dims[d], regionMin[d] + regionSize[d]));
		Assert.assertArrayEquals("saveRegion padded dims", expectedPaddedDims, loaded.dimensionsAsLongArray());

		// over the original bounds: the region holds the new values,
		// everything else is untouched
		final Interval regionInterval = Intervals.createMinSize(
				regionMin[0], regionMin[1], regionMin[2], regionSize[0], regionSize[1], regionSize[2]);
		final Cursor<Pair<UnsignedShortType, UnsignedShortType>> c = Views
				.flatIterable(Views.interval(Views.pair(img, loaded), img)).localizingCursor();
		while (c.hasNext()) {
			final Pair<UnsignedShortType, UnsignedShortType> pair = c.next();
			final int expected = Intervals.contains(regionInterval, c) ? regionValue : pair.getA().get();
			Assert.assertEquals(
					"value at " + Arrays.toString(c.positionAsLongArray()),
					expected,
					pair.getB().get());
		}
	}

	@Test
	public void testSaveNonEmpty() throws InterruptedException, ExecutionException {

		final String datasetPath = "nonEmptyTest";
		final UnsignedShortType zero = new UnsignedShortType();
		zero.setZero();

		testSaveNonEmptyShardHelper(
				datasetPath,
				this::datasetAttributes,
				img -> { N5Utils.saveNonEmptyBlock(img, n5, datasetPath, zero); });
	}

	@Test
	public void testSaveNonEmptyShard() throws InterruptedException, ExecutionException {

		final String datasetPath = "nonEmptyTestShard";
		final UnsignedShortType zero = new UnsignedShortType();
		zero.setZero();

		final DatasetAttributes shardedAttributes = shardedDatasetAttributes();

		// need to pass the DatasetAttributes to saveNonEmptyBlock because
		// the n5 format does not support sharding, but wqe can get around it
		// by using the ShardedN5Writer instance and passing a DatasetAttributes instance with the correct codecs
		testSaveNonEmptyShardHelper(
				datasetPath,
				() -> shardedAttributes,
				img -> { N5Utils.saveNonEmptyBlock(img, n5, datasetPath, shardedAttributes, zero); });

		final String datasetPath2 = "nonEmptyTestShard2";
		testSaveNonEmptyShardHelper(
				datasetPath2,
				() -> shardedAttributes,
				img -> { N5Utils.saveNonEmptyBlock(img, n5, datasetPath2, shardedAttributes, zero); });
	}

	private DatasetAttributes shardedDatasetAttributes() {

		return shardedDatasetAttributes(dimensions);
	}

	private static DatasetAttributes shardedDatasetAttributes(final long[] dimensions) {

		final DefaultShardCodecInfo blockCodec = new DefaultShardCodecInfo(
				blockSize,
				new N5BlockCodecInfo(),
				new DataCodecInfo[]{new RawCompression()},
				new RawBlockCodecInfo(),
				new DataCodecInfo[]{new RawCompression()},
				IndexLocation.END);

		return new DatasetAttributes(
				dimensions,
				shardSize,
				DataType.UINT16,
				blockCodec);
	}

	private DatasetAttributes datasetAttributes() {
		return new DatasetAttributes(dimensions, blockSize, DataType.UINT16,
				new RawCompression());
	}

	public void testSaveNonEmptyShardHelper(
			final String datasetPath,
			final Supplier<DatasetAttributes> datasetAttributes,
			final Consumer<RandomAccessibleInterval<UnsignedShortType>> saveNonEmpty
			) throws InterruptedException, ExecutionException {

		final ArrayImg<UnsignedShortType, ?> img = ArrayImgs.unsignedShorts(dimensions);

		// dimensions are : {20, 28, 36}
		// block size is 	{ 5,  7,  9}
		// shard size is 	{10, 14, 18}
		// 4x4x4 block grid, set only "diagonal blocks" (i,i,i) i in [0,3]
		// as a result, in the  2x2x2 shard grid, only the "diagonal shards" (i,i,i) i in [0,1]
		// will exist (because they contain non-empty blocks)
		ArrayRandomAccess<UnsignedShortType> ra = img.randomAccess();
		ra.setPositionAndGet(0,0,0).set(1);
		ra.setPositionAndGet(5,7,9).set(1);
		ra.setPositionAndGet(10,14,18).set(1);
		ra.setPositionAndGet(15,21,27).set(1);

		final UnsignedShortType zero = new UnsignedShortType();
		zero.setZero();

		final DatasetAttributes attrs = datasetAttributes.get();

		n5.remove(datasetPath);
		DatasetAttributes attributes = n5.createDataset(datasetPath, attrs);
		saveNonEmpty.accept(img);

		final CellIntervals blocks = new CellGrid(dimensions, blockSize).cellIntervals();
		final Cursor<Interval> c = blocks.cursor();
		final long[] blockPos = new long[3];
		while (c.hasNext()) {
			c.fwd();
			c.localize(blockPos);
			final DataBlock<?> blk = n5.readChunk(datasetPath, attributes, blockPos);
			if (blockPos[0] == blockPos[1] && blockPos[0] == blockPos[2]) {
				assertNotNull(blk);
			} else {
				assertNull(blk);
			}
		}
	}

	@Test
	public void testOpenWithBoundedSoftRefCache() throws IOException {

		// existing dataset
		{
			final ArrayImg<UnsignedShortType, ?> img = ArrayImgs.unsignedShorts(data, dimensions);
			N5Utils.save(img, n5, datasetName, blockSize, new RawCompression());
			final RandomAccessibleInterval<UnsignedShortType> loaded = N5Utils
					.openWithBoundedSoftRefCache(n5, datasetName, MAX_NUM_CACHE_ENTRIES);
			for (final Pair<UnsignedShortType, UnsignedShortType> pair : Views
					.flatIterable(Views.interval(Views.pair(img, loaded), img)))
				Assert.assertEquals(pair.getA().get(), pair.getB().get());
			MatcherAssert
					.assertThat(
							((CachedCellImg<UnsignedShortType, ?>)loaded).getAccessType(),
							CoreMatchers.instanceOf(ShortAccess.class));
		}

		// empty dataset with default value
		{
			final RandomAccessibleInterval<UnsignedShortType> loaded = N5Utils
					.openWithBoundedSoftRefCache(
							n5,
							EMPTY_DATASET,
							MAX_NUM_CACHE_ENTRIES,
							new UnsignedShortType(EMPTY_BLOCK_VALUE));
			Views.iterable(loaded).forEach(val -> Assert.assertEquals(EMPTY_BLOCK_VALUE, val.get()));
			MatcherAssert
					.assertThat(
							((CachedCellImg<UnsignedShortType, ?>)loaded).getAccessType(),
							CoreMatchers.instanceOf(ShortAccess.class));
		}
	}

	@Test
	public void testVolatileOpenWithBoundedSoftRefCache() throws IOException {

		// existing dataset
		{
			final ArrayImg<UnsignedShortType, ?> img = ArrayImgs.unsignedShorts(data, dimensions);
			N5Utils.save(img, n5, datasetName, blockSize, new RawCompression());
			final RandomAccessibleInterval<UnsignedShortType> loaded = N5Utils
					.openVolatileWithBoundedSoftRefCache(n5, datasetName, MAX_NUM_CACHE_ENTRIES);
			for (final Pair<UnsignedShortType, UnsignedShortType> pair : Views
					.flatIterable(Views.interval(Views.pair(img, loaded), img)))
				Assert.assertEquals(pair.getA().get(), pair.getB().get());
			Assert.assertEquals(UnsignedShortType.class, loaded.getType().getClass());
			MatcherAssert
					.assertThat(
							((CachedCellImg<UnsignedShortType, ?>)loaded).getAccessType(),
							CoreMatchers.instanceOf(VolatileAccess.class));
			MatcherAssert
					.assertThat(
							((CachedCellImg<UnsignedShortType, ?>)loaded).getAccessType(),
							CoreMatchers.instanceOf(ShortAccess.class));
		}

		// empty dataset with default value
		{
			final RandomAccessibleInterval<UnsignedShortType> loaded = N5Utils
					.openVolatileWithBoundedSoftRefCache(
							n5,
							EMPTY_DATASET,
							MAX_NUM_CACHE_ENTRIES,
							new UnsignedShortType(EMPTY_BLOCK_VALUE));
			Views.iterable(loaded).forEach(val -> Assert.assertEquals(EMPTY_BLOCK_VALUE, val.get()));
			Assert.assertEquals(UnsignedShortType.class, loaded.getType().getClass());
			MatcherAssert
					.assertThat(
							((CachedCellImg<UnsignedShortType, ?>)loaded).getAccessType(),
							CoreMatchers.instanceOf(VolatileAccess.class));
			MatcherAssert
					.assertThat(
							((CachedCellImg<UnsignedShortType, ?>)loaded).getAccessType(),
							CoreMatchers.instanceOf(ShortAccess.class));
		}
	}

	@Test
	public void testDeleteAllBlocks() {

		final ArrayImg<UnsignedShortType, ?> img = ArrayImgs.unsignedShorts(data, dimensions);
		N5Utils.save(img, n5, datasetName, blockSize, new RawCompression());

		CachedCellImg<UnsignedShortType, ?> loaded = N5Utils.open(n5, datasetName);
		assertOnlyBlocksDeleted( img, loaded, p -> false);

		N5Utils.deleteBlock(new FinalInterval(dimensions), n5, datasetName);
		assertOnlyBlocksDeleted( img, N5Utils.open(n5, datasetName), p -> true);
	}

	@Test
	public void testDeleteSingleBlockExplicitOffset() {

		// Overload: deleteBlock(Interval, N5Writer, String, long[] gridOffset)
		// Block grid is 4x4x4. Delete interior block (1,2,1),
		// voxels [5,9]x[14,20]x[9,17].
		final ArrayImg<UnsignedShortType, ShortArray> img = ArrayImgs.unsignedShorts(data, dimensions);
		N5Utils.save(img, n5, datasetName, blockSize, new RawCompression());

		final long[] blockPosition = {1, 2, 1};
		final Interval singleBlock = new FinalInterval(
				new long[]{blockSize[0], blockSize[1], blockSize[2]});
		N5Utils.deleteBlock(singleBlock, n5, datasetName, blockPosition);

		assertOnlyBlocksDeleted(img, N5Utils.open(n5, datasetName),
				pos -> Arrays.equals(pos, blockPosition));
	}

	@Test
	public void testDeleteSingleBlockByIntervalMin() {

		// Overload: deleteBlock(Interval, N5Writer, String)
		// Non-zero-min interval: min is the voxel origin of block (2,1,2).
		// gridOffset is derived as min[d] / blockSize[d] → {2,1,2}.
		final ArrayImg<UnsignedShortType, ShortArray> img = ArrayImgs.unsignedShorts(data, dimensions);
		N5Utils.save(img, n5, datasetName, blockSize, new RawCompression());

		final long[] target = {2, 1, 2};
		final long[] voxelMin = {
				target[0] * blockSize[0],
				target[1] * blockSize[1],
				target[2] * blockSize[2]};
		final long[] voxelMax = {
				voxelMin[0] + blockSize[0] - 1,
				voxelMin[1] + blockSize[1] - 1,
				voxelMin[2] + blockSize[2] - 1};

		N5Utils.deleteBlock(new FinalInterval(voxelMin, voxelMax), n5, datasetName);

		assertOnlyBlocksDeleted(img, N5Utils.open(n5, datasetName),
				pos -> Arrays.equals(pos, target));
	}

	@Test
	public void testDeleteBlockRegion() {

		// Overload: deleteBlock(Interval, N5Writer, String, long[] gridOffset)
		// Delete a 2x2x2 region of blocks starting at grid offset (1,1,1),
		// i.e. grid positions (1,1,1) through (2,2,2) — 8 out of 64 blocks.
		final ArrayImg<UnsignedShortType, ShortArray> img = ArrayImgs.unsignedShorts(data, dimensions);
		N5Utils.save(img, n5, datasetName, blockSize, new RawCompression());

		final long[] blockGridOffset = {1, 1, 1};
		final Interval region = new FinalInterval(new long[]{
				2 * blockSize[0],
				2 * blockSize[1],
				2 * blockSize[2]});

		N5Utils.deleteBlock(region, n5, datasetName, blockGridOffset);
		assertOnlyBlocksDeleted(img, N5Utils.open(n5, datasetName),
				pos -> (pos[0] == 1 || pos[0] == 2) &&
						(pos[1] == 1 || pos[1] == 2) &&
						(pos[2] == 1 || pos[2] == 2));
	}

	private short[] fillData(final int[] size) {

		return Arrays.copyOf(excessData, Arrays.stream(size).reduce(1, (a, b) -> a * b));
	}

	/**
	 * Iterates every block in the dataset's grid and asserts: - blocks where
	 * isDeleted returns true → all pixels are 0 - blocks where isDeleted
	 * returns false → all pixels match original
	 */
	private void assertOnlyBlocksDeleted(
			final ArrayImg<UnsignedShortType, ?> original,
			final RandomAccessibleInterval<UnsignedShortType> loaded,
			final Predicate<long[]> isDeleted) {

		final CellIntervals blocks = new CellGrid(dimensions, blockSize).cellIntervals();
		final Cursor<Interval> c = blocks.cursor();
		final long[] blockPos = new long[3];
		while (c.hasNext()) {
			final Interval block = c.next();
			c.localize(blockPos);
			final String label = "block " + Arrays.toString(blockPos);
			if (isDeleted.test(blockPos)) {
				for (final UnsignedShortType val : Views.interval(loaded, block))
					Assert.assertEquals(label + " should be 0", 0, val.get());
			} else {
				for (final Pair<UnsignedShortType, UnsignedShortType> pair : Views.flatIterable(Views.interval(Views.pair(original, loaded), block)))
					Assert.assertEquals(label + " should be intact",
							pair.getA().get(), pair.getB().get());
			}
		}
	}

	@Test
	public void testBlockSize() throws IOException {

		n5.remove(datasetName);
		final DatasetAttributes datasetAttributes = new DatasetAttributes(
				dimensions,
				blockSize,
				DataType.UINT16,
				new GzipCompression());
		n5.createDataset(datasetName, datasetAttributes);

		final int[] blockSize000 = new int[blockSize.length];
		Arrays.setAll(blockSize000, i -> blockSize[i] - 2);
		final ShortArrayDataBlock block000 = new ShortArrayDataBlock(
				blockSize000,
				new long[]{0, 0, 0},
				fillData(blockSize000));
		n5.writeChunk(datasetName, datasetAttributes, block000);

		final int[] blockSize001 = new int[blockSize.length];
		Arrays.setAll(blockSize001, i -> blockSize[i] + 2);
		final ShortArrayDataBlock block001 = new ShortArrayDataBlock(
				blockSize001,
				new long[]{0, 0, 1},
				fillData(blockSize001));
		n5.writeChunk(datasetName, datasetAttributes, block001);

		final RandomAccessibleInterval<UnsignedShortType> img = N5Utils.open(n5, datasetName);

		final IntervalView<UnsignedShortType> interval000 = Views
				.interval(
						img,
						new long[]{0, 0, 0},
						new long[]{blockSize000[0] - 1, blockSize000[1] - 1, blockSize000[2] - 1});

		int i = 0;
		for (final UnsignedShortType t : interval000)
			assertTrue(t.getShort() == excessData[i++]);

		final IntervalView<UnsignedShortType> interval001 = Views
				.interval(
						img,
						new long[]{0, 0, blockSize[2]},
						new long[]{blockSize[0] - 1, blockSize[1] - 1, blockSize[2] + blockSize[2] - 1});

		i = 0;
		final ArrayImg<UnsignedShortType, ShortArray> referenceDataImg = ArrayImgs
				.unsignedShorts(
						excessData,
						blockSize001[0],
						blockSize001[1],
						blockSize001[2]);
		final Cursor<UnsignedShortType> c = Views
				.interval(
						referenceDataImg,
						new long[]{0, 0, 0},
						new long[]{blockSize[0] - 1, blockSize[1] - 1, blockSize[2] - 1})
				.cursor();
		final Cursor<UnsignedShortType> d = interval001.cursor();
		while (c.hasNext())
			assertTrue(c.next().valueEquals(d.next()));
	}

//	@Test
//	public void testShard() throws IOException {
//
//		final String shardDset = "shardDataset";
//
//		final int nx = 20;
//		final int ny = 16;
//		final int[] data = IntStream.range(0, nx * ny).toArray();
//		final ArrayImg<IntType, IntArray> img = ArrayImgs.ints(data, nx, ny);
//
//		final int[] readData = new int[data.length];
//		final ArrayImg<IntType, IntArray> imgRead = ArrayImgs.ints(readData, nx, ny);
//
//		final int[] shardSize = new int[] { 10, 8 };
//		final int[] blkSize = new int[] { 5, 4 };
//
//		n5sharded.remove(shardDset);
//		N5Utils.save(img, n5sharded, shardDset, shardSize, blkSize, new RawCompression());
//
//		assertTrue(n5sharded.datasetExists(shardDset));
//
//		final DatasetAttributes attrs = n5sharded.getDatasetAttributes(shardDset);
//		assertTrue("attributes not sharded", attrs.isSharded());
//		assertArrayEquals("block size incorrect", blkSize, attrs.getBlockSize());
//		assertArrayEquals("shard size incorrect", shardSize, attrs.getShardSize());
//
//		CachedCellImg<IntType, ?> tmp = N5Utils.open(n5sharded, shardDset);
//		LoopBuilder.setImages(tmp, imgRead).forEachPixel((x, y) -> {
//			y.set(x);
//		});
//
//		assertArrayEquals("data incorrect", data, readData);
//	}

}
