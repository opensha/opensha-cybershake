package org.opensha.sha.cybershake.calc.mcer;

import static org.junit.Assert.*;

import java.io.File;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.opensha.sha.cybershake.constants.CyberShakeStudy;

public class CyberShakeMCErGridWriterTest {

	@Rule
	public TemporaryFolder tmp = new TemporaryFolder();

	@Test
	public void testGridDirNamesStudy() {
		// the 15.4 name is the folder already in UGMS-opensha-backend/data
		assertEquals("cs_study_15_4", dirName("STUDY_15_4"));
		assertEquals("cs_study_22_12_lf", dirName("STUDY_22_12_LF"));
		assertEquals("cs_study_22_12_hf", dirName("STUDY_22_12_HF"));
	}

	private String dirName(String study) {
		return CyberShakeMCErGridWriter.getGridDir(tmp.getRoot(), CyberShakeMCErGridWriter.parseStudy(study)).getName();
	}

	@Test(expected = IllegalArgumentException.class)
	public void testOtherStudyRejected() {
		CyberShakeMCErGridWriter.parseStudy("STUDY_24_8_LF");
	}

	@Test
	public void testExistingGridsNotOverwritten() throws Exception {
		File dir = tmp.newFolder("cs_study_15_4");
		assertTrue(new File(dir, "mcer_prob_spectrum_0.002.bin").createNewFile());
		// left by a run that stopped early
		assertEquals(dir, CyberShakeMCErGridWriter.getGridDir(tmp.getRoot(), CyberShakeStudy.STUDY_15_4));
		assertTrue(new File(dir, "mcer_det_spectrum_0.002.bin").createNewFile());
		assertThrows(IllegalStateException.class,
				() -> CyberShakeMCErGridWriter.getGridDir(tmp.getRoot(), CyberShakeStudy.STUDY_15_4));
	}

}
