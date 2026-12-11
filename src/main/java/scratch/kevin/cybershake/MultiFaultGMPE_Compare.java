package scratch.kevin.cybershake;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.opensha.commons.data.CSVFile;
import org.opensha.commons.data.Site;
import org.opensha.commons.data.siteData.CONUS_Versions;
import org.opensha.commons.data.siteData.SiteData;
import org.opensha.commons.data.siteData.impl.CONUS_SiteDataProvider;
import org.opensha.commons.param.Parameter;
import org.opensha.commons.util.FileNameUtils;
import org.opensha.nshmp.shaded.gmm.NshmpGmm;
import org.opensha.nshmp.shaded.gmm.NshmpGroundMotion;
import org.opensha.nshmp.shaded.gmm.NshmpGroundMotions;
import org.opensha.nshmp.shaded.tree.NshmpLogicTree;
import org.opensha.sha.earthquake.EqkRupture;
import org.opensha.sha.faultSurface.CompoundSurface;
import org.opensha.sha.faultSurface.RuptureSurface;
import org.opensha.sha.imr.AttenRelRef;
import org.opensha.sha.imr.ScalarIMR;
import org.opensha.sha.imr.attenRelImpl.nshmp.GroundMotionLogicTreeFilter;
import org.opensha.sha.imr.attenRelImpl.nshmp.NSHMP_GMM_Wrapper;
import org.opensha.sha.imr.param.IntensityMeasureParams.SA_Param;
import org.opensha.sha.imr.param.SiteParams.DepthTo1pt0kmPerSecParam;
import org.opensha.sha.imr.param.SiteParams.DepthTo2pt5kmPerSecParam;

import com.google.common.base.Preconditions;

import scratch.kevin.bbp.BBP_Site;
import scratch.kevin.bbp.BBP_SourceFile;

public class MultiFaultGMPE_Compare {

	public static void main(String[] args) throws IOException {
		ScalarIMR[] gmpes = {
				// original NGA-W2's
//				AttenRelRef.ASK_2014.get(),
//				AttenRelRef.BSSA_2014.get(),
//				AttenRelRef.CB_2014.get(),
//				AttenRelRef.CY_2014.get(),
				
				// USGS 2018 basin-modified NGA-W2's
				new NSHMP_GMM_Wrapper.Single(NshmpGmm.ASK_14_BASIN),
				new NSHMP_GMM_Wrapper.Single(NshmpGmm.BSSA_14_BASIN),
				new NSHMP_GMM_Wrapper.Single(NshmpGmm.CB_14_BASIN),
				new NSHMP_GMM_Wrapper.Single(NshmpGmm.CY_14_BASIN),
		};
		boolean filterNshmpEpistemicBranches = true;
		
//		CONUS_Versions siteDataVersions = null;
		CONUS_Versions siteDataVersions = CONUS_Versions.NSHM18; // to use basin depth data from NSHM18
		
//		File dir = new File("/home/kevin/CyberShake/multifault_gmpe_calcs/landers");
//		List<BBP_SourceFile> segments = List.of(
//				BBP_SourceFile.readFile(new File(dir, "landers_v16_08_1_seg1.src")),
//				BBP_SourceFile.readFile(new File(dir, "landers_v16_08_1_seg2.src")),
//				BBP_SourceFile.readFile(new File(dir, "landers_v16_08_1_seg3.src")));
//		List<BBP_Site> bbpSites = BBP_Site.readFile(new File(dir, "landers_v19_06_2.stl"));
//		double mag = 7.22;
		
		File dir = new File("/home/kevin/CyberShake/multifault_gmpe_calcs/ridgecrest");
		List<BBP_SourceFile> segments = List.of(
				BBP_SourceFile.readFile(new File(dir, "ridgecrest-c_v20_09_1_seg1.src")),
				BBP_SourceFile.readFile(new File(dir, "ridgecrest-c_v20_09_1_seg2.src")),
				BBP_SourceFile.readFile(new File(dir, "ridgecrest-c_v20_09_1_seg3.src")));
		List<BBP_Site> bbpSites = BBP_Site.readFile(new File(dir, "ridgecrest_c_v20_08_1.stl"));
		double mag = 7.08;
		
		
		double rake = segments.get(0).getFocalMechanism().getRake();
		
		List<RuptureSurface> segSurfaces = new ArrayList<>();
		for (BBP_SourceFile segment : segments)
			segSurfaces.add(segment.getSurface().getQuadSurface());
		
		CompoundSurface fullSurf = CompoundSurface.get(segSurfaces);
		EqkRupture rup = new EqkRupture(mag, rake, fullSurf, null);
		
		for (ScalarIMR gmpe : gmpes) {
			gmpe.setParamDefaults();
			
			if (filterNshmpEpistemicBranches && gmpe instanceof NSHMP_GMM_Wrapper nshmpGmm) {
				// filter it to only supply the original GMs, not an epi low/off/high mix
				nshmpGmm.setGroundMotionTreeFilter(new GroundMotionLogicTreeFilter.StringMatching(NshmpGroundMotions.EPI_OFF));
			}
			
			gmpe.setIntensityMeasure(SA_Param.NAME);
			gmpe.setEqkRupture(rup);
			
			String paramMeta = gmpe.getAllParamMetadata();
			FileWriter metaFile = new FileWriter(new File(dir, FileNameUtils.simplify(gmpe.getShortName())+"_metadata.txt"));
			metaFile.write(paramMeta+"\n");
			metaFile.close();
		}
		double[] periods = {0.01, 0.02, 0.05, 0.075, 0.1, 0.15, 0.2, 0.3, 0.4, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 7.5, 10.0};
		
		SiteData<Double> z10Provider = null;
		SiteData<Double> z25Provider = null;
		
		if (siteDataVersions != null) {
			z10Provider = new CONUS_SiteDataProvider(CONUS_SiteDataProvider.TYPE_DEPTH_TO_1_0, siteDataVersions);
			z25Provider = new CONUS_SiteDataProvider(CONUS_SiteDataProvider.TYPE_DEPTH_TO_2_5, siteDataVersions);
		}
		
		int numValidZ10 = 0;
		int numInvalidZ10 = 0;
		int numValidZ25 = 0;
		int numInvalidZ25 = 0;
		
		List<Site> sites = new ArrayList<>();
		for (BBP_Site bbpSite : bbpSites) {
			Site site = bbpSite.buildGMPE_Site(null);
			for (ScalarIMR gmpe : gmpes) {
				for (Parameter<?> siteParam : gmpe.getSiteParams()) {
					if (!site.containsParameter(siteParam))
						site.addParameter((Parameter<?>) siteParam.clone());
				}
			}
			
			if (z10Provider != null && site.containsParameter(DepthTo1pt0kmPerSecParam.NAME)) {
				double z10 = z10Provider.getValue(site.getLocation());
				if (z10Provider.isValueValid(z10)) {
					site.setValue(DepthTo1pt0kmPerSecParam.NAME, Double.valueOf(z10 * 1e3 /* km -> m */));
					numValidZ10++;
				} else {
					numInvalidZ10++;
				}
			}
			if (z25Provider != null && site.containsParameter(DepthTo2pt5kmPerSecParam.NAME)) {
				double z25 = z25Provider.getValue(site.getLocation());
				if (z25Provider.isValueValid(z25)) {
					site.setValue(DepthTo2pt5kmPerSecParam.NAME, Double.valueOf(z25));
					numValidZ25++;
				} else {
					numInvalidZ25++;
				}
			}
			
			sites.add(site);
		}
		
		if (z10Provider != null && numValidZ10 < sites.size())
			System.out.println("Only  "+numValidZ10+"/"+sites.size()+" had valid Z1.0 data ("+(numValidZ10+numInvalidZ10)+" tested)");
		if (z25Provider != null && numValidZ25 < sites.size())
			System.out.println("Only  "+numValidZ25+"/"+sites.size()+" had valid Z2.5 data ("+(numValidZ25+numInvalidZ25)+" tested)");
		
		CSVFile<String> sitesCSV = new CSVFile<>(true);
		List<String> sitesHeader = new ArrayList<>();
		sitesHeader.add("Site Name");
		sitesHeader.add("Latitude");
		sitesHeader.add("Longitude");
		for (Parameter<?> param : sites.get(0))
			sitesHeader.add(param.getName());
		sitesCSV.addLine(sitesHeader);
		for (Site site : sites) {
			List<String> line = new ArrayList<>(sitesHeader.size());
			line.add(site.getName());
			line.add((float)site.getLocation().lat+"");
			line.add((float)site.getLocation().lon+"");
			for (Parameter<?> param : site)
				line.add(param.getValue()+"");
			sitesCSV.addLine(line);
		}
		sitesCSV.writeToFile(new File(dir, "sites.csv"));
		
		boolean multiTreeWarned = false;
		
		for (double period : periods) {
			for (ScalarIMR gmpe : gmpes)
				SA_Param.setPeriodInSA_Param(gmpe.getIntensityMeasure(), period);
			File outputFile = new File(dir, "gmpe_results_"+(float)period+"s.csv");
			CSVFile<String> csv = new CSVFile<>(true);
			List<String> header = new ArrayList<>();
			header.add("Site Name");
			header.add("Latitude");
			header.add("Longitude");
			for (ScalarIMR gmpe : gmpes) {
				header.add(gmpe.getShortName()+" ln mean");
				header.add(gmpe.getShortName()+" sigma");
			}
			csv.addLine(header);
			for (Site site : sites) {
				List<String> line = new ArrayList<>(csv.getNumCols());
				line.add(site.getName());
				line.add((float)site.getLocation().lat+"");
				line.add((float)site.getLocation().lon+"");
				for (ScalarIMR gmpe : gmpes) {
					gmpe.setSite(site);
					if (gmpe instanceof NSHMP_GMM_Wrapper nshmpGmm) {
						NshmpLogicTree<NshmpGroundMotion> tree = nshmpGmm.getGroundMotionTree();
						if (tree.size() > 1) {
							if (filterNshmpEpistemicBranches) {
								throw new IllegalStateException("GM tree filter still returned multiple branches:\n"+tree);
							} else if (!multiTreeWarned) { 
								System.err.println("WARNING: The NSHMP GMM returned a logic tree with multiple values, "
										+ "meaning that the supplied median and sigma values are averages that won't "
										+ "produce the same hazard as average hazard computed with each tree leave individually. "
										+ "Future warnings will be suppressed. Tree:\n"+tree);
								multiTreeWarned = true;
							}
						}
					}
					line.add((float)gmpe.getMean()+"");
					line.add((float)gmpe.getStdDev()+"");
				}
				csv.addLine(line);
			}
			
			csv.writeToFile(outputFile);
		}
	}

}
