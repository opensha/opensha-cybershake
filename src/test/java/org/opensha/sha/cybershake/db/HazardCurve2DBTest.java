package org.opensha.sha.cybershake.db;

import static org.junit.Assert.*;

import java.io.File;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class HazardCurve2DBTest {

	@Rule
	public TemporaryFolder tmp = new TemporaryFolder();

	@Test
	public void testCurveIDsForRun() throws Exception {
		File file = tmp.newFile("curves.sqlite");
		try (Connection conn = DriverManager.getConnection("jdbc:sqlite:"+file); Statement stat = conn.createStatement()) {
			stat.execute("CREATE TABLE Hazard_Curves (Hazard_Curve_ID INT, Run_ID INT, Hazard_Dataset_ID INT, "
					+"IM_Type_ID INT, Curve_Date TEXT)");
			stat.execute("INSERT INTO Hazard_Curves VALUES (1,9306,115,151,'2022-12-01'), (2,9306,115,151,'2023-01-01')");
		}
		DBAccess db = Cybershake_OpenSHA_DBApplication.getSQLiteDB(file);
		try {
			HazardCurve2DB curves2db = new HazardCurve2DB(db);
			// newest first
			assertEquals(List.of(2, 1), curves2db.getAllHazardCurveIDsForRun(9306, 115, 151));
			// none at this period: empty, not null
			assertEquals(List.of(), curves2db.getAllHazardCurveIDsForRun(9306, 115, 146));
		} finally {
			db.destroy();
		}
	}

}
