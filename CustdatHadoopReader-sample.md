This sample only differs from the [CustdatReader sample](CustdatReader-sample) in that it runs in an Apache Hadoop environment. So it helps if you read the [CustdatReader sample](CustdatReader-sample) page first.

Before you run this sample please make sure you have a recent version of Hadoop properly installed. This release was tested with [Apache Hadoop 2.4.1](http://www.us.apache.org/dist/hadoop/common/hadoop-2.4.1/).

The hadoop sample comes with an [Ant](http://ant.apache.org/) script called *build-hadoop.xml*.

The *build-hadoop.xml* script runs the same generation and compilation steps as the *build.xml* so these won't be described here.

Where it gets more interesting is in the last execution step.

In the case of Unix, that step looks like this (simplified):

```xml
    <target name="launch" depends="compile">

      <exec executable="hadoop" osfamily="unix" failonerror="true">
        <env key="HADOOP_CLASSPATH" path="${classpath.unix}"/>
        <arg value="--config" />
        <arg value="${confdir}/hadoop-local-unix" />
        <arg value="${hadoopSampleClassName}" />
        <arg value="file://${inFile}" />
        <arg value="file://${outdir}" />
      </exec>

    </target>
```

This runs the hadoop command line utility passing a number of parameters.

* The HADOOP_CLASSPATH variable will contain the list of libraries and classes that are needed to run the *CustdatHadoopReader* MapReduce job. This will contain the LegStar runtime libraries and the classes compiled at the second step of *build-hadoop.xml*.

* The --config parameter and the next argument places Hadoop in local (non-distributed) mode

* Next comes the name of the java class for the MapReduce job. In our case, it is *com.legstar.avro.samples.custdat.CustdatHadoopReader*

* Then comes the location of the input mainframe file on the file system

* Finally there is the folder that the MapReduce job will create to place its output. Please note that this folder must not exist prior to execution so, if this is not your first run, you might want to use the clean-and-launch target provided.

The *CustdatHadoopReader* uses the mapreduce API (not the older mapred API) and looks like this:

```java
public class CustdatHadoopReader extends Configured implements Tool {

    public static void main(String[] args) throws Exception {
        int res = ToolRunner.run(new Configuration(), new CustdatHadoopReader(), args);
        System.exit(res);
    }
    
    public int run(String[] args) throws Exception {

        // Create configuration
        Configuration conf = this.getConf();

        // Create job
        Job job = Job.getInstance(conf);
        job.setJobName("recordsPerCustomer");
        job.setJarByClass(CustdatHadoopReader.class);

        // Setup MapReduce classes
        job.setMapperClass(MyMapper.class);
        job.setReducerClass(MyReducer.class);

        // Set only 1 reduce task
        job.setNumReduceTasks(1);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        job.setInputFormatClass(ZosRdwAvroInputFormat.class);
        Cob2AvroJob.setInputKeyCobolContext(job, EbcdicCobolContext.class);
        Cob2AvroJob.setInputKeyRecordType(job, CobolCustomerData.class);
        Cob2AvroJob.setInputRecordMatcher(job, CustdatZosRdwRecordMatcher.class);
        AvroJob.setInputKeySchema(job, CustomerData.getClassSchema());
        job.setMapperClass(MyMapper.class);

        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        job.setReducerClass(MyReducer.class);

        // Execute job
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static class MyMapper extends
            Mapper < AvroKey < CustomerData >, NullWritable, Text, IntWritable > {

        public void map(AvroKey < CustomerData > key, NullWritable value,
                Context context) throws IOException, InterruptedException {
            CharSequence customerName = key.datum().getPersonalData()
                    .getCustomerName();
            context.write(new Text(customerName.toString()), new IntWritable(1));
        }
    }

    public static class MyReducer extends
            Reducer < Text, IntWritable, Text, IntWritable > {

        public void reduce(Text key, Iterable < IntWritable > values,
                Context context) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }
            context.write(key, new IntWritable(sum));
        }
    }

}
```

This is a classic counting job where we count how many times the same customer name appears in the incoming mainframe file.

Actually, there are only a few differences from a situation where you would be [reading Avro records directly off an Avro file](http://avro.apache.org/docs/current/mr.html).

The major differences are:

```java
        job.setInputFormatClass(ZosRdwAvroInputFormat.class);
```

The *ZosRdwAvroInputFormat* class used as the input format. This is part of the legstar.avro delivery and where most of the complexity related to dealing with Hadoop is hidden.

```java
        Cob2AvroJob.setInputKeyRecordType(job, CobolCustomerData.class);
```

This instructs the Reader as to what LegStar converter support class should be used. *CobolCustomerData* is one of the classes that was generated and compiled during the first 2 steps of *build-hadoop.xml*.

```java
        Cob2AvroJob.setInputRecordMatcher(job, CustdatZosRdwRecordMatcher.class);
```

This configuration parameter is needed because of [Hadoop MapReduce splits](http://wiki.apache.org/hadoop/HadoopMapReduce). If the incoming mainframe file is large enough, its content will be delivered to the MapReduce jobs in splits. Each split is a section of the incoming file and MapReduce jobs can run in parallel, potentially on different nodes.

Because the Hadoop splitting logic is unaware of where mainframe records start and end in the incoming file, splits tend to occur outside record boundaries.

This means a MapReduce job might get a split that starts with what's left of a previous mainframe record (spanning 2 splits).

The *CustdatZosRdwRecordMatcher* code is there to help us skip such remnants of a partial record so that we can start processing at the next record boundary.

Please note that *CustdatZosRdwRecordMatcher* was not generated, it is hand written code that is specific to the mainframe file provided as a sample. It looks like this:

```java
public class CustdatZosRdwRecordMatcher extends RdwCobolComplexTypeFinder {

    public CustdatZosRdwRecordMatcher() {
        super(new EbcdicCobolContext(), new CobolCustomerData(), "customerId");
    }

}
```

This looks for the signature of a CobolCustomerData record by checking fields from the start for the record to the "customerId" field (inclusive), verifying that data conforms to these fields types. Once a sequence of bytes conforming to that signature is found, we consider we found the start of a record.

