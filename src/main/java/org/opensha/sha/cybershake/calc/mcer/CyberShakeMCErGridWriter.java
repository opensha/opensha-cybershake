package org.opensha.sha.cybershake.calc.mcer;

import java.io.File;
import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;
import org.opensha.commons.data.function.DiscretizedFunc;
import org.opensha.commons.data.xyz.ArbDiscrGeoDataSet;
import org.opensha.commons.data.xyz.GeoDataSet;
import org.opensha.commons.exceptions.GMT_MapException;
import org.opensha.commons.geo.Location;
import org.opensha.commons.geo.Region;
import org.opensha.commons.util.MarkdownUtils;
import org.opensha.commons.util.MarkdownUtils.TableBuilder;
import org.opensha.sha.calc.hazardMap.BinaryHazardCurveWriter;
import org.opensha.sha.calc.mcer.AbstractMCErProbabilisticCalc;
import org.opensha.sha.cybershake.constants.CyberShakeStudy;
import org.opensha.sha.cybershake.calc.RuptureProbabilityModifier;
import org.opensha.sha.cybershake.db.CachedPeakAmplitudesFromDB;
import org.opensha.sha.cybershake.db.CybershakeIM;
import org.opensha.sha.cybershake.db.CybershakeIM.CyberShakeComponent;
import org.opensha.sha.cybershake.db.CybershakeRun;
import org.opensha.sha.cybershake.db.CybershakeSite;
import org.opensha.sha.cybershake.db.CybershakeSiteInfo2DB;
import org.opensha.sha.cybershake.db.DBAccess;
import org.opensha.sha.cybershake.db.HazardCurve2DB;
import org.opensha.sha.cybershake.db.Runs2DB;
import org.opensha.sha.cybershake.db.SiteInfo2DB;
import org.opensha.sha.earthquake.ERF;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.HashBasedTable;
import com.google.common.collect.Table;
import com.google.common.primitives.Doubles;

/**
 * Builds the CyberShake probabilistic and deterministic MCER grid files for one study: 15.4, 22.12 LF or 22.12 HF. The
 * study is a required argument and names the output folder, e.g. {@code cs_study_22_12_lf}, which gets:
 *
 * <ul>
 * <li>{@code mcer_prob_spectrum_0.002.bin}: RotD100 probabilistic (risk-targeted) ground motions, from the study's hazard
 * curves. Written first, after a few minutes.</li>
 * <li>{@code mcer_det_spectrum_0.002.bin}: RotD100 deterministic (84th percentile) ground motions, from its peak
 * amplitudes. Takes an hour or more for Study 22.12. Has no deterministic lower limit applied.</li>
 * <li>{@code prob_2s.xyz}, {@code det_2s.xyz}, and so on: the values at the CyberShake sites, which GMT interpolates to
 * the 0.002 degree grids above.</li>
 * <li>A map ({@code .png}) of each {@code .xyz} file, and an index page.</li>
 * </ul>
 *
 * <p>These are two of the seven grid files that {@link CyberShakeScatterWriter} makes for Study 15.4. The other five
 * ({@code mcer_det_lower}, {@code mcer}, {@code bse_2e}, {@code bse_1e} and {@code sle}) aren't made here. The ASCE 7-16
 * calculator of the UGMS web tool uses those, so this doesn't replace the original Study 15.4 folder.</p>
 *
 * <p>Needs the {@code gmt} command, and the SCEC map server for the maps.</p>
 */
public class CyberShakeMCErGridWriter {

	/** studies that this has been set up for */
	static final Set<CyberShakeStudy> STUDIES = EnumSet.of(CyberShakeStudy.STUDY_15_4, CyberShakeStudy.STUDY_22_12_LF,
			CyberShakeStudy.STUDY_22_12_HF);
	private static final double[] PERIODS = {2d, 3d, 4d, 5d, 7.5, 10d};
	private static final CyberShakeComponent COMPONENT = CyberShakeComponent.RotD100;
	private static final double SPACING = 0.002;
	static final String PROB_FILE = "mcer_prob_spectrum_"+(float)SPACING+".bin";
	static final String DET_FILE = "mcer_det_spectrum_"+(float)SPACING+".bin";

	private final CyberShakeStudy study;
	/** site values (g) by period */
	private final Map<Double, GeoDataSet> prob = new HashMap<>(), det = new HashMap<>();
	private final Set<String> sites = new TreeSet<>(), skippedSites = new TreeSet<>();
	/** the site of each run that was used */
	private final Map<CybershakeRun, Location> runLocs = new LinkedHashMap<>();

	CyberShakeMCErGridWriter(CyberShakeStudy study) {
		this.study = study;
		for (double period : PERIODS) {
			prob.put(period, new ArbDiscrGeoDataSet(true));
			det.put(period, new ArbDiscrGeoDataSet(true));
		}
	}

	/**
	 * @throws IllegalArgumentException if this isn't the name of one of the {@link #STUDIES}
	 */
	static CyberShakeStudy parseStudy(String name) {
		for (CyberShakeStudy study : STUDIES)
			if (study.name().equals(name))
				return study;
		throw new IllegalArgumentException("--study must be one of "+Joiner.on(", ").join(STUDIES)+", got "+name);
	}

	/**
	 * The study's grid folder, which must not already have grid files. A probabilistic file on its own is allowed, as it's
	 * what a run that stopped early leaves.
	 */
	static File getGridDir(File outputDir, CyberShakeStudy study) {
		File dir = new File(outputDir, "cs_"+study.getDirName());
		File[] grids = dir.listFiles((d, name) -> name.endsWith(".bin") && !name.equals(PROB_FILE));
		Preconditions.checkState(grids == null || grids.length == 0,
				"%s already has grid files; move them or choose another --output-dir", dir);
		return dir;
	}

	GeoDataSet getProb(double period) {
		return prob.get(period);
	}

	GeoDataSet getDet(double period) {
		return det.get(period);
	}

	/**
	 * The study's runs, one per site. Only runs with RotD100 curves are considered, as {@link CyberShakeStudy#runFetcher()}
	 * otherwise keeps the newest run at a site, and some Study 22.12 sites have a newer run with only RotD50 curves.
	 */
	List<CybershakeRun> fetchRuns() {
		return study.runFetcher().hasHazardCurves(study.getDatasetIDs(), getIM(PERIODS[0]).getID()).fetch();
	}

	/**
	 * Calculates the probabilistic values at the site of each run. Runs without a RotD100 hazard curve in this study at
	 * every period are skipped.
	 */
	void calcProb(List<CybershakeRun> runs) {
		DBAccess db = study.getDB();
		HazardCurve2DB curves2db = new HazardCurve2DB(db);
		CybershakeSiteInfo2DB sites2db = new CybershakeSiteInfo2DB(db);
		Preconditions.checkState(study.getDatasetIDs().length == 1, "Expected one dataset for %s", study);
		int datasetID = study.getDatasetIDs()[0];

		for (CybershakeRun run : runs) {
			int runID = run.getRunID();
			CybershakeSite site = sites2db.getSiteFromDB(run.getSiteID());
			Preconditions.checkNotNull(site, "No site for run %s", runID);

			List<DiscretizedFunc> curves = new ArrayList<>();
			for (double period : PERIODS) {
				List<Integer> curveIDs = curves2db.getAllHazardCurveIDsForRun(runID, datasetID, getIM(period).getID());
				// newest first; null if the curve has no points
				DiscretizedFunc curve = curveIDs.isEmpty() ? null : curves2db.getHazardCurve(curveIDs.get(0));
				if (curve == null)
					break;
				curves.add(curve);
			}
			if (curves.size() < PERIODS.length) {
				System.out.println("Skipping run "+runID+" at "+site.short_name+": no hazard curve at "
						+(float)PERIODS[curves.size()]+" s");
				skippedSites.add(site.short_name);
				continue;
			}
			Preconditions.checkState(sites.add(site.short_name), "More than one usable run at %s", site.short_name);

			Location loc = site.createLocation();
			runLocs.put(run, loc);
			for (int p=0; p<PERIODS.length; p++)
				set(prob, PERIODS[p], loc, AbstractMCErProbabilisticCalc.calcRTGM(curves.get(p)));
		}
		// sites with another run that was used weren't skipped
		skippedSites.removeAll(sites);
		Preconditions.checkState(!sites.isEmpty(), "No usable runs for %s", study);
		System.out.println(sites.size()+" sites; no usable run at: "+skippedSites);
	}

	/**
	 * Calculates the deterministic values at the sites used by {@link #calcProb(List)}
	 */
	void calcDet() throws SQLException {
		ERF erf = study.getERF();
		CyberShakeMCErDeterministicCalc detCalc = new CyberShakeMCErDeterministicCalc(
				new LargestRupAmps(erf), erf, COMPONENT);
		int count = 0;
		for (Map.Entry<CybershakeRun, Location> entry : runLocs.entrySet()) {
			int runID = entry.getKey().getRunID();
			System.out.println("Deterministic site "+(++count)+"/"+runLocs.size()+", run "+runID);
			for (double period : PERIODS)
				set(det, period, entry.getValue(), detCalc.calc(runID, getIM(period)).getVal());
		}
	}

	/**
	 * Gets only the peak amplitudes that {@link CyberShakeMCErDeterministicCalc} uses, those of each source's largest
	 * magnitude, for all periods at once. They're about 6% of the total in Study 22.12, and getting all of them takes about
	 * 15 times as long.
	 */
	private class LargestRupAmps extends CachedPeakAmplitudesFromDB {

		private final ERF erf;
		private final RuptureProbabilityModifier probMod;
		private final SiteInfo2DB sites2db;
		private final Runs2DB runs2db;
		private int loadedRunID = -1;
		/** amplitudes of the loaded run by IM type ID */
		private Map<Integer, double[][][]> amps;

		LargestRupAmps(ERF erf) {
			super(study.getDB(), null, erf);
			this.erf = erf;
			probMod = CyberShakeMCErDeterministicCalc.getProbMod(erf);
			sites2db = new SiteInfo2DB(study.getDB());
			runs2db = new Runs2DB(study.getDB());
		}

		@Override
		public double[][][] getAllIM_Values(int runID, CybershakeIM im) throws SQLException {
			if (runID != loadedRunID) {
				amps = load(runID);
				loadedRunID = runID;
			}
			return amps.get(im.getID());
		}

		private Map<Integer, double[][][]> load(int runID) throws SQLException {
			Map<Integer, double[][][]> ret = new HashMap<>();
			for (double period : PERIODS)
				ret.put(getIM(period).getID(), new double[erf.getNumSources()][][]);
			String imIDs = Joiner.on(",").join(ret.keySet());

			CybershakeRun run = runs2db.getRun(runID);
			for (int sourceID : sites2db.getSrcIdsForSite(run.getSiteID(), run.getERFID())) {
				List<Integer> rupIDs = getLargestRups(sourceID,
						sites2db.getRupIdsForSite(run.getSiteID(), run.getERFID(), sourceID));
				// the primary key starts with run, source and rupture, but the database otherwise picks a slower index
				ResultSet rs = dbaccess.selectData("SELECT IM_Type_ID,Rupture_ID,IM_Value FROM "+TABLE_NAME
						+" FORCE INDEX (PRIMARY) WHERE Run_ID="+runID+" AND Source_ID="+sourceID
						+" AND Rupture_ID IN ("+Joiner.on(",").join(rupIDs)+") AND IM_Type_ID IN ("+imIDs+")");
				Table<Integer, Integer, List<Double>> vals = HashBasedTable.create();
				while (rs.next()) {
					int imID = rs.getInt(1), rupID = rs.getInt(2);
					if (!vals.contains(imID, rupID))
						vals.put(imID, rupID, new ArrayList<>());
					vals.get(imID, rupID).add(rs.getDouble(3));
				}
				rs.close();
				for (int imID : ret.keySet()) {
					double[][] rupVals = new double[erf.getNumRuptures(sourceID)][];
					for (int rupID : rupIDs) {
						Preconditions.checkState(vals.contains(imID, rupID),
								"No amplitudes for run %s, IM %s, source %s, rupture %s", runID, imID, sourceID, rupID);
						rupVals[rupID] = Doubles.toArray(vals.get(imID, rupID));
					}
					ret.get(imID)[sourceID] = rupVals;
				}
			}
			return ret;
		}

		/**
		 * Those of the given ruptures that {@link CyberShakeMCErDeterministicCalc} would use
		 */
		private List<Integer> getLargestRups(int sourceID, List<Integer> siteRupIDs) {
			List<Integer> rupIDs = CyberShakeMCErDeterministicCalc.getRupIDsForDeterm(erf, sourceID, probMod);
			rupIDs.retainAll(siteRupIDs);
			Preconditions.checkState(!rupIDs.isEmpty(), "No ruptures for source %s", sourceID);
			double maxMag = 0d;
			for (int rupID : rupIDs)
				maxMag = Math.max(maxMag, erf.getRupture(sourceID, rupID).getMag());
			double minMag = maxMag - CyberShakeMCErDeterministicCalc.mag_range;
			rupIDs.removeIf(rupID -> erf.getRupture(sourceID, rupID).getMag() < minMag);
			return rupIDs;
		}
	}

	private CybershakeIM getIM(double period) {
		return CyberShakeMCErProbabilisticCalc.getIMsForPeriods(study.getDB(), COMPONENT, List.of(period)).get(0);
	}

	private static void set(Map<Double, GeoDataSet> scatters, double period, Location loc, double val) {
		Preconditions.checkState(Double.isFinite(val) && val > 0, "Bad value at %s, %s s: %s", loc, period, val);
		GeoDataSet scatter = scatters.get(period);
		Preconditions.checkState(!scatter.contains(loc), "More than one site at %s", loc);
		scatter.set(loc, val);
	}

	/**
	 * Writes the site values, then the interpolated grid
	 */
	private void writeGrid(Map<Double, GeoDataSet> scatters, String prefix, File file) throws IOException {
		for (double period : PERIODS)
			ArbDiscrGeoDataSet.writeXYZFile(scatters.get(period), new File(file.getParentFile(),
					prefix+"_"+CyberShakeScatterWriter.optionalDigitDF.format(period)+"s.xyz"));
		Map<Location, DiscretizedFunc> spectra = new HashMap<>();
		for (double period : PERIODS)
			CyberShakeScatterWriter.loadSpecta(spectra,
					CyberShakeScatterWriter.interpolate(scatters.get(period), study.getRegion(), SPACING), period);
		new BinaryHazardCurveWriter(file).writeCurves(spectra);
		System.out.println("Wrote "+file);
	}

	private void writeReport(File dir) throws IOException, GMT_MapException {
		Region region = study.getRegion();
		List<String> lines = new ArrayList<>();
		lines.add("# "+study.getName()+" MCER Grids");
		lines.add("");
		lines.addAll(study.getMarkdownMetadataTable());
		lines.add("");
		lines.add("* **Dataset:** "+study.getDatasetIDs()[0]);
		lines.add("* **Component:** "+COMPONENT);
		lines.add("* **Sites:** "+sites.size()
				+(skippedSites.isEmpty() ? "" : " (no usable data at "+Joiner.on(", ").join(skippedSites)+")"));
		lines.add("");
		for (double period : PERIODS) {
			String t = CyberShakeScatterWriter.optionalDigitDF.format(period)+"s";
			File probMap = CyberShakeScatterWriter.writePlot(prob.get(period), region, period, dir, "prob_"+t,
					study.getName()+" "+t+" Probabilistic", true);
			File detMap = CyberShakeScatterWriter.writePlot(det.get(period), region, period, dir, "det_"+t,
					study.getName()+" "+t+" Deterministic", true);
			lines.add("## "+t+" Maps");
			lines.add("");
			TableBuilder table = MarkdownUtils.tableBuilder();
			table.addLine("**Probabilistic**", "**Deterministic**");
			table.addLine("![Prob]("+probMap.getName()+")", "![Det]("+detMap.getName()+")");
			lines.addAll(table.build());
			lines.add("");
		}
		MarkdownUtils.writeReadmeAndHTML(lines, dir);
	}

	private static void checkGMT() throws IOException {
		try {
			Process p = new ProcessBuilder("gmt", "--version").redirectErrorStream(true).start();
			p.getInputStream().readAllBytes();
			Preconditions.checkState(p.waitFor() == 0, "The gmt command doesn't work");
		} catch (IOException e) {
			throw new IOException("The gmt command is needed to interpolate, but wasn't found", e);
		} catch (InterruptedException e) {
			throw new RuntimeException(e);
		}
	}

	private static Options createOptions() {
		Options ops = new Options();
		ops.addRequiredOption("s", "study", true, "CyberShake study: "+Joiner.on(", ").join(STUDIES));
		ops.addRequiredOption("o", "output-dir", true,
				"Folder in which the study's grid folder is created, e.g. the UGMS-opensha-backend data folder");
		return ops;
	}

	public static void main(String[] args) {
		CommandLine cmd;
		CyberShakeStudy study;
		try {
			cmd = new DefaultParser().parse(createOptions(), args);
			study = parseStudy(cmd.getOptionValue("study"));
		} catch (ParseException | IllegalArgumentException e) {
			System.err.println(e.getMessage());
			new HelpFormatter().printHelp(CyberShakeMCErGridWriter.class.getSimpleName(), createOptions(), true);
			System.exit(2);
			return;
		}
		try {
			// check everything that could stop the run before the slow part
			checkGMT();
			File dir = getGridDir(new File(cmd.getOptionValue("output-dir")), study);
			Preconditions.checkState(dir.isDirectory() || dir.mkdirs(), "Couldn't create %s", dir);

			CyberShakeMCErGridWriter writer = new CyberShakeMCErGridWriter(study);
			writer.calcProb(writer.fetchRuns());
			writer.writeGrid(writer.prob, "prob", new File(dir, PROB_FILE));
			writer.calcDet();
			writer.writeGrid(writer.det, "det", new File(dir, DET_FILE));
			writer.writeReport(dir);
		} catch (Throwable e) {
			// the database connection thread would otherwise keep a failed run alive
			e.printStackTrace();
			System.exit(1);
		}
		System.exit(0);
	}

}
