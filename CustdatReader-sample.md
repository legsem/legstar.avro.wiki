When you unzip the distribution file, you get a *samples* folder that contains the CustdatReader sample.

This sample shows how you could read a Mainframe file, whose records are described by a COBOL copybook, and get each record in turn as an [Avro Specific Record](http://avro.apache.org/docs/current/api/java/org/apache/avro/specific/package-summary.html#package_description)

The sample comes with an [Ant](http://ant.apache.org/) script called *build.xml* that performs the following steps:

##1. Run the Cob2AvroGeneratorMain utility

The Cob2AvroGeneratorMain utility, which is included in the distribution, takes as input the CUSTDAT.cob COBOL copybook from the *cobol* sub folder.

The ant script fragment that runs the utility looks like this:

```xml
    <target name="generate" depends="init">
        <java classname="com.legstar.avro.generator.Cob2AvroGeneratorMain" fork="true" failonerror="true">
            <arg line="-i ${cobdir} -o ${gendir} -p ${genpkgpfx}"/>
            <classpath path="${project.classpath}"/>
        </java>
    </target>

```
The *cobdir* variable points to the folder containing COBOL copybooks and the *gendir* folder is where you want generated artifacts to be stored.

The *genpkgpfx* variable is the package name prefix for generated java classes (the complete package name is built from that prefix followed by the COBOL file name).

The sample CUSTDAT COBOL copybook describes a record from the Mainframe file found under the *data* sub folder and looks like this:

```cobol
       01  CUSTOMER-DATA.
           05 CUSTOMER-ID                    PIC 9(6).
           05 PERSONAL-DATA.
              10 CUSTOMER-NAME               PIC X(20).
              10 CUSTOMER-ADDRESS            PIC X(20).
              10 CUSTOMER-PHONE              PIC X(8).
           05 TRANSACTIONS.
              10 TRANSACTION-NBR             PIC 9(9) COMP.
              10 TRANSACTION OCCURS 0 TO 5
                 DEPENDING ON TRANSACTION-NBR.
                 15 TRANSACTION-DATE         PIC X(8).
                 15 FILLER REDEFINES TRANSACTION-DATE.
                    20 TRANSACTION-DAY       PIC X(2).
                    20 FILLER                PIC X.
                    20 TRANSACTION-MONTH     PIC X(2).
                    20 FILLER                PIC X.
                    20 TRANSACTION-YEAR      PIC X(2).
                 15 TRANSACTION-AMOUNT       PIC S9(13)V99 COMP-3.
                 15 TRANSACTION-COMMENT      PIC X(9).
```
  Cob2AvroGeneratorMain generates several artifacts, mainly:

* An [Avro schema](http://avro.apache.org/docs/current/spec.html#schemas) called custdat.avsc under the *gen/avsc* sub folder. That schema should look like:

```json
{
  "type":"record",
  "name":"CustomerData",
  "fields":[{
      "name":"customerId",
      "type":"long"
    },
    {
      "type":{
        "type":"record",
        "name":"PersonalData",
        "fields":[{
            "name":"customerName",
            "type":"string"
          },
          {
            "name":"customerAddress",
            "type":"string"
          },
          {
            "name":"customerPhone",
            "type":"string"
          }
        ]
      },
      "name":"personalData"
    },
    {
      "type":{
        "type":"record",
        "name":"Transactions",
        "fields":[{
            "name":"transactionNbr",
            "type":"long"
          },
          {
            "type":{
              "type":"array",
              "items":{
                "type":"record",
                "name":"Transaction",
                "fields":[{
                    "name":"transactionDateChoice",
                    "type":[{
                        "name":"TransactionDate",
                        "type":"string"
                      },
                      {
                        "type":"record",
                        "name":"Filler12",
                        "fields":[{
                            "name":"transactionDay",
                            "type":"string"
                          },
                          {
                            "name":"filler14",
                            "type":"string"
                          },
                          {
                            "name":"transactionMonth",
                            "type":"string"
                          },
                          {
                            "name":"filler16",
                            "type":"string"
                          },
                          {
                            "name":"transactionYear",
                            "type":"string"
                          }
                        ]
                      }
                    ]
                  },
                  {
                    "name":"transactionAmount",
                    "type":{
                      "type":"bytes",
                      "logicalType":"decimal",
                      "precision":15,
                      "scale":2
                    }
                  },
                  {
                    "name":"transactionComment",
                    "type":"string"
                  }
                ]
              }
            },
            "name":"transaction"
          }
        ]
      },
      "name":"transactions"
    }
  ],
  "namespace":"com.legstar.avro.specific.custdat"
}
```
* LegStar Converter support classes which are used to transform Mainframe records to java. The generated converter support classes are under the *gen/java* sub folder in the *com.legstar.avro.samples.custdat* package (unless you changed the default *genpkgpfx* variable). These classes start with the prefix "Cobol".

* A set of [Avro Specific Records](http://avro.apache.org/docs/current/api/java/org/apache/avro/specific/package-summary.html#package_description) that match the CUSTDAT COBOL copybook. The Avro classes are also under the *gen/java* sub folder, also under the *com.legstar.avro.samples.custdat* package.

##2. Compile generated java code

The second step in the ant script is to compile the generated java classes produced by the first step.

The important thing is to have the classpath right with all needed libraries being under the *lib* folder.

This also compile the sample code from the *samples/java* folder.

In the *com.legstar.avro.samples.custdat* package, you will find the CustdatReader.java source. It looks like this:

```java
public class CustdatReader {

    // Avro schema for the Customer data record
    // Schema is generated by Cob2AvroTransGenerator
    private static final String AVRO_SHEMA_PATH = "gen/avsc/custdat.avsc";

    // Mainframe file on the file system
    // This one has a Record Descriptor Word (RDW) in front on each record
    private static final String ZOS_FILE_PATH = "data/ZOS.FCUSTDAT.RDW.bin";

    public static void main(final String[] args) throws Exception {

        Schema schema = new Schema.Parser().parse(new File(AVRO_SHEMA_PATH));

        File inFile = new File(ZOS_FILE_PATH);

        ZosVarRdwDatumReader < CustomerData > reader = new ZosVarRdwDatumReader < CustomerData >(
                new FileInputStream(inFile), inFile.length(),
                new CobolCustomerData(), schema);

        while (reader.hasNext()) {
            CustomerData avroRecord = reader.next();
            System.out
                .println("Record num="
                        + avroRecord.getCustomerId()
                        + ", customer name="
                        + avroRecord.getPersonalData().getCustomerName()
                        + ", transaction amount="
                        + (avroRecord.getTransactions().getTransaction()
                                .size() > 0 ? avroRecord.getTransactions()
                                .getTransaction().get(0)
                                .getTransactionAmount() : "none"));
        }

    }

}
```
This simple class starts by parsing the Avro schema produced in step 1.

The ZosVarRdwDatumReader class is then used to read the Mainframe file. This Reader expects mainframe records to be variable in size and each one starting with a [Record Descriptor Word (RDW)](http://en.wikipedia.org/wiki/Data_set_(IBM_mainframe)#Record_format_.28RECFM.29).

This Reader implements the Iterator interface and allows you to easily read records one at a time: the ZosVarRdwDatumReader#next method directly produces an Avro specific record instance.

##3. Run the sample

The last step in the ant script is to run the sample.

This is straightforward and should print 10000 lines worth of data.
  

