/**
 * Copyright 2007-2026 University Of Southern California
 *
 * <p>Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
 * except in compliance with the License. You may obtain a copy of the License at
 *
 * <p>http://www.apache.org/licenses/LICENSE-2.0
 *
 * <p>Unless required by applicable law or agreed to in writing, software distributed under the
 * License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing permissions and
 * limitations under the License.
 */
package edu.isi.pegasus.planner.code.gridstart.container.impl;

import static org.hamcrest.CoreMatchers.*;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.*;

import edu.isi.pegasus.common.logging.LogManager;
import edu.isi.pegasus.planner.catalog.site.classes.FileServerType;
import edu.isi.pegasus.planner.catalog.transformation.classes.Container;
import edu.isi.pegasus.planner.classes.ADag;
import edu.isi.pegasus.planner.classes.Job;
import edu.isi.pegasus.planner.classes.PegasusBag;
import edu.isi.pegasus.planner.classes.PegasusFile;
import edu.isi.pegasus.planner.classes.PlannerCache;
import edu.isi.pegasus.planner.classes.PlannerOptions;
import edu.isi.pegasus.planner.common.PegasusProperties;
import edu.isi.pegasus.planner.test.DefaultTestSetup;
import edu.isi.pegasus.planner.test.TestSetup;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;

/**
 * Tests for the CondorSingularity container shell wrapper.
 *
 * @author Karan Vahi
 */
public class CondorSingularityTest {

    private static final String TEST_JOB_ID = "preprocess_ID1";

    private static final String CONTAINER_LFN = "python3-minimal.sif";

    private PegasusBag mBag;

    private PegasusProperties mProps;

    private LogManager mLogger;

    private TestSetup mTestSetup;

    private ADag mDAG;

    private static int mTestNumber = 1;

    @BeforeEach
    public void setUp() {
        mTestSetup = new DefaultTestSetup();
        mBag = new PegasusBag();
        mTestSetup.setInputDirectory(this.getClass());
        System.out.println("Input Test Dir is " + mTestSetup.getInputDirectory());

        mProps = PegasusProperties.nonSingletonInstance();
        mBag.add(PegasusBag.PEGASUS_PROPERTIES, mProps);

        PlannerOptions options = new PlannerOptions();
        options.setExecutionSites("compute");
        options.setBaseSubmitDirectory("/tmp");
        mBag.add(PegasusBag.PLANNER_OPTIONS, options);

        mLogger = mTestSetup.loadLogger(mProps);
        mLogger.setLevel(LogManager.DEBUG_MESSAGE_LEVEL);
        mLogger.logEventStart("test.code.generator.container.CondorSingularity", "setup", "0");
        mBag.add(PegasusBag.PEGASUS_LOGMANAGER, mLogger);

        // we only need a workflow with one job
        mDAG = constructTestWorkflow();

        mLogger.logEventCompletion();
    }

    @Test
    public void testContainerImageURLWithoutBypass() {
        mLogger.logEventStart(
                "test.code.generator.container.CondorSingularity",
                "set",
                Integer.toString(mTestNumber++));
        Job j = (Job) mDAG.getNode(TEST_JOB_ID).getContent();
        CondorSingularity cs = condorSingularityInstance(null, null);
        // container is transferred via condor file io from the submit directory
        assertThat(
                cs.determineContainerImageURL(j),
                is(mBag.getPlannerOptions().getSubmitDirectory() + File.separator + CONTAINER_LFN));
        mLogger.logEventCompletion();
    }

    /** GH-2278 file URL's in the planner cache should be converted to a plain path */
    @Test
    public void testContainerImageURLWithBypassForFileURL() {
        mLogger.logEventStart(
                "test.code.generator.container.CondorSingularity",
                "set",
                Integer.toString(mTestNumber++));
        Job j = (Job) mDAG.getNode(TEST_JOB_ID).getContent();
        markContainerForBypass(j);
        CondorSingularity cs =
                condorSingularityInstance("file:///scratch/images/" + CONTAINER_LFN, "compute");
        assertThat(cs.determineContainerImageURL(j), is("/scratch/images/" + CONTAINER_LFN));
        mLogger.logEventCompletion();
    }

    /** GH-2278 non file URL's in the planner cache should be passed through as is */
    @Test
    public void testContainerImageURLWithBypassForHTTPURL() {
        mLogger.logEventStart(
                "test.code.generator.container.CondorSingularity",
                "set",
                Integer.toString(mTestNumber++));
        Job j = (Job) mDAG.getNode(TEST_JOB_ID).getContent();
        markContainerForBypass(j);
        String url = "http://example.isi.edu/images/" + CONTAINER_LFN;
        CondorSingularity cs = condorSingularityInstance(url, "compute");
        assertThat(cs.determineContainerImageURL(j), is(url));
        mLogger.logEventCompletion();
    }

    @Test
    public void testContainerImageURLWithBypassForOSDFURL() {
        mLogger.logEventStart(
                "test.code.generator.container.CondorSingularity",
                "set",
                Integer.toString(mTestNumber++));
        Job j = (Job) mDAG.getNode(TEST_JOB_ID).getContent();
        markContainerForBypass(j);
        String url = "osdf:///ospool/ap20/data/images/" + CONTAINER_LFN;
        CondorSingularity cs = condorSingularityInstance(url, "compute");
        assertThat(cs.determineContainerImageURL(j), is(url));
        mLogger.logEventCompletion();
    }

    @Test
    public void testContainerImageURLWithBypassAndNoCacheEntry() {
        mLogger.logEventStart(
                "test.code.generator.container.CondorSingularity",
                "set",
                Integer.toString(mTestNumber++));
        Job j = (Job) mDAG.getNode(TEST_JOB_ID).getContent();
        markContainerForBypass(j);
        // cache entry is for a different site than the job
        CondorSingularity cs =
                condorSingularityInstance("file:///scratch/images/" + CONTAINER_LFN, "local");
        assertThat(cs.determineContainerImageURL(j), is(""));
        mLogger.logEventCompletion();
    }

    @Test
    public void testContainerImageURLWithNoContainer() {
        Job j = (Job) mDAG.getNode(TEST_JOB_ID).getContent();
        j.setContainer(null);
        CondorSingularity cs = condorSingularityInstance(null, null);
        RuntimeException e =
                assertThrows(RuntimeException.class, () -> cs.determineContainerImageURL(j));
        assertThat(e.getMessage(), containsString("Container is null for job-" + TEST_JOB_ID));
    }

    @Test
    public void testContainerImageURLWithContainerNotInInputs() {
        Job j = (Job) mDAG.getNode(TEST_JOB_ID).getContent();
        j.getInputFiles().removeIf(pf -> pf.getLFN().equals(CONTAINER_LFN));
        CondorSingularity cs = condorSingularityInstance(null, null);
        RuntimeException e =
                assertThrows(RuntimeException.class, () -> cs.determineContainerImageURL(j));
        assertThat(
                e.getMessage(),
                containsString(
                        "Unable to find PegasusFile in the job input files for job-"
                                + TEST_JOB_ID));
    }

    @Test
    public void testContainerWorkingDirectory() {
        CondorSingularity cs = condorSingularityInstance(null, null);
        assertThat(cs.getContainerWorkingDirectory(), is("/srv"));
    }

    private void markContainerForBypass(Job j) {
        for (PegasusFile pf : j.getInputFiles()) {
            if (pf.getLFN().equals(CONTAINER_LFN)) {
                pf.setForBypassStaging();
            }
        }
    }

    /**
     * Returns an initialized CondorSingularity instance, with a planner cache optionally populated
     * with a get entry for the container.
     *
     * @param pfn the pfn to insert into the planner cache for the container, can be null
     * @param site the site for the pfn
     * @return CondorSingularity
     */
    private CondorSingularity condorSingularityInstance(String pfn, String site) {
        PlannerCache cache = new PlannerCache();
        cache.initialize(mBag, mDAG);
        if (pfn != null) {
            cache.insert(CONTAINER_LFN, pfn, site, FileServerType.OPERATION.get);
        }
        mBag.add(PegasusBag.PLANNER_CACHE, cache);

        CondorSingularity cs = new CondorSingularity();
        cs.initialize(mBag, mDAG);
        return cs;
    }

    private ADag constructTestWorkflow() {
        ADag dag = new ADag();
        dag.setLabel("test");
        dag.add(this.vanillaTestJob());
        return dag;
    }

    private Job vanillaTestJob() {
        Job j = new Job();

        j.setTXName("preprocess");
        j.setLogicalID("ID1");
        j.setName(TEST_JOB_ID);
        j.setRemoteExecutable("/usr/bin/pegasus-keg");
        j.setSiteHandle("compute");
        j.setJobType(Job.COMPUTE_JOB);
        j.addInputFile(new PegasusFile("f.in"));
        PegasusFile output = new PegasusFile("f.out");
        output.setLinkage(PegasusFile.LINKAGE.output);
        j.addOutputFile(output);

        Container c = new Container(CONTAINER_LFN);
        c.setType(Container.TYPE.singularity);
        j.setContainer(c);
        // the container is also an input file for the job
        j.addInputFile(new PegasusFile(CONTAINER_LFN));

        return j;
    }
}
