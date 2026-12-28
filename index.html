#!/usr/bin/env bash
set -u

BASE_DIR="$HOME/bdt_lab"
WORKSPACE="$HOME/workspace"
mkdir -p "$BASE_DIR" "$WORKSPACE"

log()  { printf "\n\033[1;36m[BDT]\033[0m %s\n" "$1"; }
ok()   { printf "\033[1;32m[OK]\033[0m %s\n" "$1"; }
warn() { printf "\033[1;33m[WARN]\033[0m %s\n" "$1"; }

detect_hadoop_jars() {
  HADOOP_COMMON_JAR=$(ls /usr/lib/hadoop/client/hadoop-common*.jar 2>/dev/null | head -n 1 || true)
  HADOOP_MR_JAR=$(ls /usr/lib/hadoop/client/hadoop-mapreduce-client-core*.jar 2>/dev/null | head -n 1 || true)
  HADOOP_CP="${HADOOP_COMMON_JAR}:${HADOOP_MR_JAR}"
  command -v hadoop >/dev/null 2>&1 && HADOOP_CP="${HADOOP_CP}:$(hadoop classpath)"
}

detect_spark_jars() {
  SPARK_JAR=$(ls /usr/lib/spark/assembly/spark-assembly*.jar 2>/dev/null | head -n 1 || true)
  [ -z "$SPARK_JAR" ] && SPARK_JAR=$(find /usr/lib/spark /opt/spark -name "spark-core*.jar" 2>/dev/null | head -n 1 || true)
  [ -d /usr/lib/spark/jars ] && SPARK_CP="/usr/lib/spark/jars/*" || SPARK_CP="$SPARK_JAR"
}

write_eclipse_meta() {
  local proj="$1"; shift
  local pdir="$WORKSPACE/$proj"
  mkdir -p "$pdir/src/$proj" "$pdir/bin"

  cat > "$pdir/.project" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<projectDescription>
  <name>${proj}</name>
  <buildSpec><buildCommand><name>org.eclipse.jdt.core.javabuilder</name><arguments></arguments></buildCommand></buildSpec>
  <natures><nature>org.eclipse.jdt.core.javanature</nature></natures>
</projectDescription>
EOF

  {
    echo '<?xml version="1.0" encoding="UTF-8"?><classpath>'
    echo '  <classpathentry kind="src" path="src"/>'
    echo '  <classpathentry kind="con" path="org.eclipse.jdt.launching.JRE_CONTAINER"/>'
    for jp in "$@"; do
      [ -n "$jp" ] && echo "  <classpathentry kind=\"lib\" path=\"${jp}\"/>"
    done
    echo '  <classpathentry kind="output" path="bin"/></classpath>'
  } > "$pdir/.classpath"
}

open_eclipse() {
  if command -v eclipse >/dev/null 2>&1 && [ -n "${DISPLAY:-}" ]; then
    nohup eclipse -data "$WORKSPACE" --launcher.openFile "$@" >/dev/null 2>&1 &
    ok "Eclipse opened with pre-filled files in $WORKSPACE"
  else
    warn "Eclipse GUI unavailable here; project files saved in $WORKSPACE"
  fi
}

run_exp1() {
  log "Exp 1: Temperature Analysis (Hadoop MapReduce)"
  detect_hadoop_jars
  local p="temperature_analysis"; local d="$WORKSPACE/$p" w="$BASE_DIR/exp1"
  mkdir -p "$w"
  write_eclipse_meta "$p" "$HADOOP_COMMON_JAR" "$HADOOP_MR_JAR"

  cat > "$d/src/$p/TemperatureMapper.java" <<'JAVA'
package temperature_analysis;
import java.io.IOException;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;

public class TemperatureMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
    private Text year = new Text();
    private IntWritable temperature = new IntWritable();
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String[] data = value.toString().trim().split("\\s+");
        if (data.length == 2) {
            year.set(data[0]);
            temperature.set(Integer.parseInt(data[1]));
            context.write(year, temperature);
        }
    }
}
JAVA

  cat > "$d/src/$p/TemperatureReducer.java" <<'JAVA'
package temperature_analysis;
import java.io.IOException;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Reducer;

public class TemperatureReducer extends Reducer<Text, IntWritable, Text, Text> {
    private Text result = new Text();
    public void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
        int sum = 0, count = 0, max = Integer.MIN_VALUE, min = Integer.MAX_VALUE;
        for (IntWritable val : values) {
            int t = val.get();
            sum += t; count++;
            if (t > max) max = t;
            if (t < min) min = t;
        }
        result.set("Avg=" + ((float) sum / count) + " Max=" + max + " Min=" + min);
        context.write(key, result);
    }
}
JAVA

  cat > "$d/src/$p/TemperatureDriver.java" <<'JAVA'
package temperature_analysis;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class TemperatureDriver {
    public static void main(String[] args) throws Exception {
        Job job = Job.getInstance(new Configuration(), "temperature_analysis");
        job.setJarByClass(TemperatureDriver.class);
        job.setMapperClass(TemperatureMapper.class);
        job.setReducerClass(TemperatureReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
JAVA

  open_eclipse "$d/src/$p/TemperatureMapper.java" "$d/src/$p/TemperatureReducer.java" "$d/src/$p/TemperatureDriver.java"
  javac -cp "$HADOOP_CP" -d "$d/bin" "$d/src/$p/"*.java
  jar cf "$HOME/temperature_analysis.jar" -C "$d/bin" .

  printf "2023 20\n2023 30\n2024 31\n2024 32\n2025 18\n" > "$w/temperature.txt"
  hdfs dfs -mkdir -p "/user/$USER/temp_in"
  hdfs dfs -put -f "$w/temperature.txt" "/user/$USER/temp_in/"
  hdfs dfs -rm -r -f "/user/$USER/temp_out" >/dev/null 2>&1 || true
  hadoop jar "$HOME/temperature_analysis.jar" temperature_analysis.TemperatureDriver "/user/$USER/temp_in" "/user/$USER/temp_out"
  hdfs dfs -cat "/user/$USER/temp_out/part-r-00000"
}

run_exp2() {
  log "Exp 2: Sales Analysis (Hadoop MapReduce)"
  detect_hadoop_jars
  local p="sales_analysis"; local d="$WORKSPACE/$p" w="$BASE_DIR/exp2"
  mkdir -p "$w"
  write_eclipse_meta "$p" "$HADOOP_COMMON_JAR" "$HADOOP_MR_JAR"

  cat > "$d/src/$p/SalesMapper.java" <<'JAVA'
package sales_analysis;
import java.io.IOException;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;

public class SalesMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
    private Text product = new Text();
    private IntWritable amount = new IntWritable();
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String[] data = value.toString().trim().split("\\s+");
        if (data.length == 2) {
            product.set(data[0]);
            amount.set(Integer.parseInt(data[1]));
            context.write(product, amount);
        }
    }
}
JAVA

  cat > "$d/src/$p/SalesReducer.java" <<'JAVA'
package sales_analysis;
import java.io.IOException;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Reducer;

public class SalesReducer extends Reducer<Text, IntWritable, Text, Text> {
    private Text result = new Text();
    public void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
        int total = 0;
        for (IntWritable val : values) total += val.get();
        result.set("Total Sales = " + total);
        context.write(key, result);
    }
}
JAVA

  cat > "$d/src/$p/SalesDriver.java" <<'JAVA'
package sales_analysis;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class SalesDriver {
    public static void main(String[] args) throws Exception {
        Job job = Job.getInstance(new Configuration(), "sales_analysis");
        job.setJarByClass(SalesDriver.class);
        job.setMapperClass(SalesMapper.class);
        job.setReducerClass(SalesReducer.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
JAVA

  open_eclipse "$d/src/$p/SalesMapper.java" "$d/src/$p/SalesReducer.java" "$d/src/$p/SalesDriver.java"
  javac -cp "$HADOOP_CP" -d "$d/bin" "$d/src/$p/"*.java
  jar cf "$HOME/sales_analysis.jar" -C "$d/bin" .

  printf "Laptop 50000\nMobile 20000\nLaptop 30000\nMobile 25000\nTablet 15000\nLaptop 10000\nTablet 5000\n" > "$w/sales.txt"
  hdfs dfs -mkdir -p "/user/$USER/sales_in"
  hdfs dfs -put -f "$w/sales.txt" "/user/$USER/sales_in/"
  hdfs dfs -rm -r -f "/user/$USER/sales_out" >/dev/null 2>&1 || true
  hadoop jar "$HOME/sales_analysis.jar" sales_analysis.SalesDriver "/user/$USER/sales_in" "/user/$USER/sales_out"
  hdfs dfs -cat "/user/$USER/sales_out/part-r-00000"
}

run_exp3() {
  log "Exp 3: Hive Temperature Analysis"
  local w="$BASE_DIR/exp3" out="/user/$USER/weather_output"
  mkdir -p "$w"
  printf "2023 35\n2023 36\n2023 34\n2024 38\n2024 40\n2024 37\n" > "$w/temperature.txt"
  hive -e "
    CREATE DATABASE IF NOT EXISTS WeatherDB; USE WeatherDB;
    DROP TABLE IF EXISTS Temperature;
    CREATE TABLE Temperature (temp_year INT, temp_value INT) ROW FORMAT DELIMITED FIELDS TERMINATED BY ' ';
    LOAD DATA LOCAL INPATH '${w}/temperature.txt' OVERWRITE INTO TABLE Temperature;
    SELECT * FROM Temperature;
    SELECT temp_year, AVG(temp_value), MAX(temp_value), MIN(temp_value) FROM Temperature GROUP BY temp_year ORDER BY temp_year;
    INSERT OVERWRITE DIRECTORY '${out}' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
    SELECT temp_year, AVG(temp_value), MAX(temp_value), MIN(temp_value) FROM Temperature GROUP BY temp_year ORDER BY temp_year;
  "
  hdfs dfs -cat "$out/*"
}

run_exp4() {
  log "Exp 4: Hive College Database Operations"
  local w="$BASE_DIR/exp4"
  mkdir -p "$w"
  cat > "$w/student.txt" <<'DATA'
24CS001 Arun AI_DS 3 8.75
24CS002 Bhavana AI_DS 3 8.42
24CS003 Charan CSE 3 9.10
24CS004 Deepa ECE 3 8.68
24CS005 Farhan AIML 3 8.55
24CS006 Gokul MECH 3 7.95
24CS007 Harini CIVIL 3 8.30
24CS008 Ishaan EEE 3 8.80
24CS009 Keerthi ISE 3 8.60
24CS010 Lakshya CSE 3 9.25
DATA
  hive -e "
    CREATE DATABASE IF NOT EXISTS CollegeDB; USE CollegeDB;
    DROP TABLE IF EXISTS Student;
    CREATE TABLE Student (usn STRING, name STRING, department STRING, semester INT, cgpa FLOAT) ROW FORMAT DELIMITED FIELDS TERMINATED BY ' ';
    DESCRIBE Student;
    LOAD DATA LOCAL INPATH '${w}/student.txt' OVERWRITE INTO TABLE Student;
    SELECT * FROM Student;
    SELECT name, cgpa FROM Student;
    SELECT * FROM Student WHERE department='AI_DS';
    SELECT * FROM Student ORDER BY cgpa DESC;
    SELECT COUNT(*) FROM Student;
  "
}

run_exp5() {
  log "Exp 5: Hive Employee Database Operations"
  local w="$BASE_DIR/exp5"
  mkdir -p "$w"
  printf "101 Arun IT 55000\n102 Bhavana HR 45000\n103 Charan Finance 60000\n104 Deepa IT 70000\n105 Farhan Marketing 48000\n" > "$w/employee.txt"
  hive -e "
    USE default;
    DROP TABLE IF EXISTS Employee;
    CREATE TABLE Employee (emp_id INT, name STRING, department STRING, salary INT) ROW FORMAT DELIMITED FIELDS TERMINATED BY ' ';
    DESCRIBE Employee;
    LOAD DATA LOCAL INPATH '${w}/employee.txt' OVERWRITE INTO TABLE Employee;
    SELECT * FROM Employee;
    SELECT * FROM Employee WHERE salary > 50000;
    SELECT * FROM Employee WHERE department='IT';
    SELECT COUNT(*), MAX(salary), AVG(salary) FROM Employee;
  "
}

run_exp6() {
  log "Exp 6: Hive Load and Store Data"
  local w="$BASE_DIR/exp6" out="/user/$USER/hive_employee_output"
  mkdir -p "$w"
  printf "101,Arun,IT,55000\n102,Bhavana,HR,45000\n103,Charan,Finance,60000\n104,Deepa,IT,70000\n105,Elena,HR,48000\n" > "$w/employee.csv"
  hive -e "
    CREATE DATABASE IF NOT EXISTS LoadStoreDB; USE LoadStoreDB;
    DROP TABLE IF EXISTS Employee;
    CREATE TABLE Employee (emp_id INT, name STRING, department STRING, salary INT) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',';
    LOAD DATA LOCAL INPATH '${w}/employee.csv' OVERWRITE INTO TABLE Employee;
    SELECT * FROM Employee;
    INSERT OVERWRITE DIRECTORY '${out}' ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
    SELECT * FROM Employee WHERE salary > 50000;
  "
  hdfs dfs -cat "$out/*"
}

run_exp7() {
  log "Exp 7: Hive Data Analysis (SportsDB)"
  local w="$BASE_DIR/exp7"
  mkdir -p "$w"
  printf "101 Arun Cricket 75\n102 Bhavana Football 45\n103 Charan Cricket 60\n104 Deepa Hockey 80\n105 Elena Football 55\n" > "$w/sports.txt"
  hive -e "
    CREATE DATABASE IF NOT EXISTS SportsDB; USE SportsDB;
    DROP TABLE IF EXISTS Player;
    CREATE TABLE Player (player_id INT, name STRING, sport STRING, score INT) ROW FORMAT DELIMITED FIELDS TERMINATED BY ' ';
    DESCRIBE Player;
    LOAD DATA LOCAL INPATH '${w}/sports.txt' OVERWRITE INTO TABLE Player;
    SELECT * FROM Player;
    SELECT * FROM Player WHERE score > 50;
    SELECT sport, COUNT(*) FROM Player GROUP BY sport;
  "
}

run_exp8() {
  log "Exp 8: Spark Employee Analysis (Java)"
  detect_spark_jars
  local p="EmployeeAnalysis"; local d="$WORKSPACE/$p"
  write_eclipse_meta "$p" "$SPARK_JAR"

  cat > "$HOME/employee.csv" <<'DATA'
emp_id,name,department,salary
101,Arun,IT,55000
102,Bhavana,HR,45000
103,Charan,Finance,60000
104,Deepa,IT,70000
105,Farhan,Marketing,48000
106,Gokul,HR,52000
107,Harini,Finance,65000
108,Ishaan,IT,58000
109,Keerthi,Marketing,47000
110,Lakshya,IT,75000
DATA

  cat > "$d/src/$p/EmployeeAnalysis.java" <<'JAVA'
package EmployeeAnalysis;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.*;
import org.apache.spark.api.java.function.Function;

public class EmployeeAnalysis {
    public static void main(String[] args) {
        String path = args.length > 0 ? args[0] : "file://" + System.getProperty("user.home") + "/employee.csv";
        JavaSparkContext sc = new JavaSparkContext(new SparkConf().setAppName("EmployeeAnalysis").setMaster("local[*]"));
        JavaRDD<String> emp = sc.textFile(path);

        System.out.println("All Employees:");
        for (String x : emp.collect()) System.out.println(x);

        System.out.println("\nSalary > 50000:");
        JavaRDD<String> high = emp.filter(new Function<String, Boolean>() {
            public Boolean call(String x) {
                if (x == null || x.trim().isEmpty() || x.startsWith("emp_id")) return false;
                String[] a = x.split(",");
                return a.length >= 4 && Double.parseDouble(a[3].trim()) > 50000;
            }
        });
        for (String x : high.collect()) System.out.println(x);

        System.out.println("\nIT Employees:");
        JavaRDD<String> it = emp.filter(new Function<String, Boolean>() {
            public Boolean call(String x) {
                if (x == null || x.trim().isEmpty() || x.startsWith("emp_id")) return false;
                String[] a = x.split(",");
                return a.length >= 4 && a[2].trim().equals("IT");
            }
        });
        for (String x : it.collect()) System.out.println(x);

        double max = 0, sum = 0; int cnt = 0;
        for (String x : emp.collect()) {
            if (x == null || x.trim().isEmpty() || x.startsWith("emp_id")) continue;
            String[] a = x.split(",");
            if (a.length < 4) continue;
            double s = Double.parseDouble(a[3].trim());
            if (s > max) max = s;
            sum += s; cnt++;
        }
        System.out.println("\nIT count=" + it.count() + " Total=" + (emp.count() - 1) + " Max=" + max + " Avg=" + (cnt > 0 ? sum / cnt : 0));
        sc.stop();
    }
}
JAVA

  open_eclipse "$d/src/$p/EmployeeAnalysis.java"
  javac -cp "$SPARK_CP" -d "$d/bin" "$d/src/$p/EmployeeAnalysis.java"
  jar cf "$HOME/EmployeeAnalysis.jar" -C "$d/bin" .
  spark-submit --class EmployeeAnalysis.EmployeeAnalysis "$HOME/EmployeeAnalysis.jar" "file://$HOME/employee.csv" | tee "$HOME/Employee.txt"
}

run_exp9() {
  log "Exp 9: Crop Production Visualization (Python)"
  local w="$BASE_DIR/exp9"
  mkdir -p "$w"
  cat > "$w/crop_production.csv" <<'DATA'
State_Name,District_Name,Crop,Production
Karnataka,Mysore,Rice,250000
Tamil Nadu,Madurai,Wheat,180000
Andhra Pradesh,Guntur,Maize,320000
Kerala,Kochi,Coconut,150000
Maharashtra,Pune,Sugarcane,450000
Punjab,Amritsar,Wheat,380000
Haryana,Hisar,Rice,290000
Gujarat,Ahmedabad,Cotton,350000
Odisha,Cuttack,Rice,220000
Bihar,Patna,Maize,275000
Rajasthan,Jaipur,Bajra,410000
West Bengal,Kolkata,Rice,310000
Telangana,Hyderabad,Cotton,280000
Uttar Pradesh,Kanpur,Wheat,420000
Madhya Pradesh,Bhopal,Soybean,360000
DATA

  cat > "$w/CropVisualization.py" <<'PY'
from __future__ import print_function
import csv

crops = {}
with open("crop_production.csv", "r") as f:
    for row in csv.DictReader(f):
        try:
            crops[row["Crop"].strip()] = crops.get(row["Crop"].strip(), 0.0) + float(row["Production"])
        except Exception:
            pass

top = sorted(crops.items(), key=lambda x: x[1], reverse=True)[:10]
print("Top 10 Crops by Production")
with open("top_crops.txt", "w") as t, open("top_crops.svg", "w") as s:
    s.write("<svg width='900' height='520' xmlns='http://www.w3.org/2000/svg'>\n")
    y = 40
    for c, p in top:
        print(c, p)
        t.write("%s: %.2f\n" % (c, p))
        bw = int(p / 2000)
        s.write("<text x='10' y='%d' font-size='14'>%s</text>\n" % (y, c))
        s.write("<rect x='130' y='%d' width='%d' height='20' fill='#2563eb'/>\n" % (y - 15, bw))
        s.write("<text x='%d' y='%d' font-size='12'>%.0f</text>\n" % (140 + bw, y, p))
        y += 45
    s.write("</svg>\n")
print("Saved: top_crops.txt & top_crops.svg")
PY

  local py="python3"; command -v python3 >/dev/null 2>&1 || py="python"
  (cd "$w" && $py CropVisualization.py)
  cp -f "$w/top_crops.txt" "$w/top_crops.svg" "$HOME/"
}

run_exp10() {
  log "Exp 10: Basic HBase Operations"
  hbase shell <<'HBASE'
if exists('Employee')
  disable 'Employee'
  drop 'Employee'
end
create 'Employee', 'info'
list
put 'Employee', '101', 'info:name', 'Arun'
put 'Employee', '101', 'info:department', 'IT'
put 'Employee', '101', 'info:salary', '55000'
put 'Employee', '102', 'info:name', 'Bhavana'
put 'Employee', '102', 'info:department', 'HR'
put 'Employee', '102', 'info:salary', '45000'
put 'Employee', '103', 'info:name', 'Charan'
put 'Employee', '103', 'info:department', 'Finance'
put 'Employee', '103', 'info:salary', '60000'
put 'Employee', '104', 'info:name', 'Deepa'
put 'Employee', '104', 'info:department', 'IT'
put 'Employee', '104', 'info:salary', '70000'
scan 'Employee'
get 'Employee', '103'
get 'Employee', '103', 'info:name'
describe 'Employee'
exit
HBASE
}

dispatch() {
  case "$1" in
    1|2|3|4|5|6|7|8|9|10) "run_exp$1" ;;
    all|a) for i in 1 2 3 4 5 6 7 8 9 10; do "run_exp$i"; done ;;
    *) warn "Invalid choice: $1" ;;
  esac
}

if [ $# -gt 0 ]; then
  for arg in "$@"; do dispatch "$arg"; done
  exit 0
fi

while true; do
  echo ""
  read -r -p "Choose your experiment (1 2 3 4 5 6 7 8 9 10 | all | q): " input
  [ "$input" = "q" ] || [ "$input" = "0" ] && exit 0
  for num in $input; do
    dispatch "$num"
  done
done
