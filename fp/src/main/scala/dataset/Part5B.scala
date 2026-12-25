package dataset

import dataset.util.XMLDatafile.Badge
import scala.io.Source
import scala.util.matching.Regex

/**
 * PART 5A - DATASET2 / StackOverFlow Badges
 *
 * In this assignment you will be asked to finish reading in a not quite xml file
 * The file is one big list of lines such as
 *
 * <row Id="1" UserId="3" Name="Nice Question" Date="2012-03-06T18:53:16.300" Class="3" TagBased="False" />
 *
 * For this assignment you first have to prep your data a bit, and then it's 
 * on to answering questions. This part is worth 9 points
 */
object Part5B {

  /** Q28 (3p)
   * Included is a first example of reading in a file:
   * `sourceAsListString` generates a `List[String]`
   *
   * We would like you to finish `source` converting this into a List of
   * case class Badge, i.e. make sure the return type for source is
   * `List[Badge]`, you can find Badge in the util folder
   */
  val sourceAsListString = Source.fromResource("First6200Badges.xml").getLines.toList.drop(2).dropRight(1)


  val source: List[Badge] = Source.fromResource("First6200Badges.xml").getLines().toList.drop(2).dropRight(1)
  	.map(line => {
      val pattern: Regex = """(\w+=".+?")""".r

      val attributes = pattern.findAllIn(line).toList
      val fields = attributes.map(s => s.split("=")(1).replaceAll("\"", ""))

      Badge(
        id = fields(0).toInt,
        uid = fields(1).toInt,
        name = fields(2),
        badgeDate = fields(3),
        badgeclass = fields(4).toInt,
        tagbased = fields(5).toBoolean
      )
  	})

  /**
   * Again you can use this to get some output
   */
  def main(args: Array[String]): Unit = {
//    println(showResults(sourceAsListString))
    showResultsBadge(source)

    println(easiestAttainableBadge(source))

    println(yearOverview(source))
  }

  def showResults(input: List[String]): Unit = input.foreach(println)

  def showResultsBadge(input: List[Badge]): Unit = input.take(10).foreach(println)

  /** Q29 (3p)
   *
   * What is the easiest attainable badge? (the one obtained the most times)
   * Output a tuple of its name and nr
   */
  def easiestAttainableBadge(input: List[Badge]): (String, Int) = {
    val mostPop = input.groupBy(badge => badge.name)
      .values
      .reduceLeft((mostCommon, currBadgeList) => if (currBadgeList.size > mostCommon.size) currBadgeList else mostCommon)

    (mostPop.head.name, mostPop.size)
  }

  /** Q30 (3p)
   *
   * Return a tuple of tuples of the least productive and most productive
   * year, together with the nr of badges earned
   */
  def yearOverview(input: List[Badge]): ((Int, Int), (Int, Int)) = {
    val years = input.map(b => b.badgeDate.substring(0, 4).toInt)

    val counter = years.groupBy(identity).mapValues(_.size)
    val minYear = counter.reduceLeft { (acc, curr) => if (curr._2 < acc._2) curr else acc }._1
    val maxYear = counter.reduceLeft { (acc, curr) => if (curr._2 > acc._2) curr else acc }._1

    ((minYear, counter(minYear)), (maxYear, counter(maxYear)))
  }

  // END OF PART 5B

}
