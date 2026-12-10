package org.opensha.sha.cybershake.calc.mcer;

import static org.junit.Assert.*;

import java.io.File;
import java.util.HashMap;
import java.util.Map;

import org.apache.commons.cli.DefaultParser;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.opensha.commons.data.function.ArbitrarilyDiscretizedFunc;
import org.opensha.commons.data.function.DiscretizedFunc;
import org.opensha.commons.geo.Location;
import org.opensha.sha.calc.hazardMap.BinaryHazardCurveWriter;
import org.opensha.sha.cybershake.calc.mcer.UGMS_WebToolCalc.SpectraSource;
import org.opensha.sha.cybershake.calc.mcer.UGMS_WebToolCalc.SpectraType;

public class UGMS_WebToolCalcTest {

	@Rule
	public TemporaryFolder tmp = new TemporaryFolder();

	/**
	 * The CyberShake side's MCER is its probabilistic spectrum, with no deterministic cap and no USGS query. Runs
	 * offline: the CyberShake grid is made here, and the location is outside the velocity model, so the (empty) basin
	 * depth files are never read.
	 */
	@Test
	public void testCyberShakeMCERIsProbabilistic() throws Exception {
		double spacing = 0.002;
		Map<Location, ArbitrarilyDiscretizedFunc> grid = new HashMap<>();
		for (int i=0; i<3; i++) {
			for (int j=0; j<3; j++) {
				ArbitrarilyDiscretizedFunc func = new ArbitrarilyDiscretizedFunc();
				// far above any deterministic cap
				func.set(2d, 50d);
				func.set(5d, 20d);
				func.set(10d, 10d);
				grid.put(new Location(i*spacing, j*spacing), func);
			}
		}
		new BinaryHazardCurveWriter(tmp.newFile(SpectraType.MCER_PROB.getFileName(spacing))).writeCurves(grid);
		File depthFile = tmp.newFile("depth.bin");
		UGMS_WebToolCalc calc = new UGMS_WebToolCalc(new DefaultParser().parse(UGMS_WebToolCalc.createOptions(),
				new String[] {"--cs-data-dir", tmp.getRoot().getPath(), "--cs-spacing", spacing+"", "--vel-model-id", "13",
						"--z10-file", depthFile.getPath(), "--z25-file", depthFile.getPath(),
						"--latitude", "0.002", "--longitude", "0.002", "--class", "D",
						"--output-dir", tmp.newFolder("out").getPath()}));

		DiscretizedFunc mcer = calc.getCalcSpectrum(SpectraType.MCER, SpectraSource.CYBERSHAKE);
		assertEquals(3, mcer.size());
		assertEquals(50d, mcer.getY(2d), 1e-9);
		assertEquals(20d, mcer.getY(5d), 1e-9);
		assertEquals(10d, mcer.getY(10d), 1e-9);
	}
}
